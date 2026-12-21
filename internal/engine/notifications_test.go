package engine

import (
	"errors"
	"testing"
)

func TestSecondWaitHitsTheLimit(t *testing.T) {
	n := newNotifications()
	n.setMaxWaits(1)
	release, err := n.acquire(Principal{Tenant: "t", Subject: "owner"}, "folder")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err = n.acquire(Principal{Tenant: "t", Subject: "owner"}, "folder"); !errors.Is(err, ErrWaitLimit) {
		t.Fatalf("second wait: %v", err)
	}
	n.setMaxWaits(0)
	n.mu.Lock()
	got := n.maxWaits
	n.mu.Unlock()
	if got != defaultMaxWaitsPerPrincipal {
		t.Fatalf("zero restores %d, got %d", defaultMaxWaitsPerPrincipal, got)
	}
}

func TestEntryReadWakesWaitersDuringListenGap(t *testing.T) {
	for name, note := range map[string]func(*notifications, uint64){
		"single": func(n *notifications, v uint64) { n.noteVersion("folder", v) },
		"batch":  func(n *notifications, v uint64) { n.noteVersions(map[string]uint64{"folder": v}) },
	} {
		t.Run(name, func(t *testing.T) {
			n := newNotifications()
			sub := &multiWait{wake: make(chan struct{}, 1)}
			release, err := n.acquireFolders(Principal{Tenant: "t", Subject: "s"}, []FolderWait{{Folder: "folder"}}, sub)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			n.notify("folder", 5)
			<-sub.wake
			sub.take()
			ch := n.channel("folder")
			note(n, 5)
			note(n, 4)
			select {
			case <-ch:
				t.Fatal("unchanged or stale read woke waiter")
			default:
			}
			// A second waiter reads the commit before LISTEN reconnects.
			note(n, 6)
			select {
			case <-ch:
			default:
				t.Fatal("existing waiter missed version 6")
			}
			select {
			case <-sub.wake:
				if got := sub.take()["folder"]; got != 6 {
					t.Fatalf("got version %d, want 6", got)
				}
			default:
				t.Fatal("multi-wait missed version 6")
			}
		})
	}
}
