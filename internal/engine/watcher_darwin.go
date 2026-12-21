//go:build darwin

package engine

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/ebitengine/purego"
)

// FSEvents uses one stream for the whole tree, avoiding kqueue's descriptor per file.
// Callback info contains an integer handle, never a retained Go pointer.
var macEvents struct {
	once          sync.Once
	err           error
	callback      uintptr
	handlers      sync.Map
	next          atomic.Uint64
	stringCreate  func(uintptr, string, uint32) uintptr
	arrayCreate   func(uintptr, unsafe.Pointer, int64, uintptr) uintptr
	release       func(uintptr)
	getLoop       func() uintptr
	runLoop       func(uintptr, float64, bool) int32
	stopLoop      func(uintptr)
	create        func(uintptr, uintptr, unsafe.Pointer, uintptr, uint64, float64, uint32) uintptr
	schedule      func(uintptr, uintptr, uintptr)
	start         func(uintptr) bool
	stop          func(uintptr)
	invalidate    func(uintptr)
	streamRelease func(uintptr)
}

func initMacEvents() {
	macEvents.once.Do(func() {
		cf, e := purego.Dlopen("/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation", purego.RTLD_NOW|purego.RTLD_GLOBAL)
		if e != nil {
			macEvents.err = e
			return
		}
		cs, e := purego.Dlopen("/System/Library/Frameworks/CoreServices.framework/CoreServices", purego.RTLD_NOW|purego.RTLD_GLOBAL)
		if e != nil {
			macEvents.err = e
			return
		}
		bind := func(target any, lib uintptr, name string) {
			if macEvents.err != nil {
				return
			}
			ptr, e := purego.Dlsym(lib, name)
			if e != nil {
				macEvents.err = e
				return
			}
			purego.RegisterFunc(target, ptr)
		}
		bind(&macEvents.stringCreate, cf, "CFStringCreateWithCString")
		bind(&macEvents.arrayCreate, cf, "CFArrayCreate")
		bind(&macEvents.release, cf, "CFRelease")
		bind(&macEvents.getLoop, cf, "CFRunLoopGetCurrent")
		bind(&macEvents.runLoop, cf, "CFRunLoopRunInMode")
		bind(&macEvents.stopLoop, cf, "CFRunLoopStop")
		bind(&macEvents.create, cs, "FSEventStreamCreate")
		bind(&macEvents.schedule, cs, "FSEventStreamScheduleWithRunLoop")
		bind(&macEvents.start, cs, "FSEventStreamStart")
		bind(&macEvents.stop, cs, "FSEventStreamStop")
		bind(&macEvents.invalidate, cs, "FSEventStreamInvalidate")
		bind(&macEvents.streamRelease, cs, "FSEventStreamRelease")
		if macEvents.err == nil {
			macEvents.callback = purego.NewCallback(func(stream, info, num uintptr, paths, flags unsafe.Pointer, ids uintptr) {
				if v, ok := macEvents.handlers.Load(info); ok {
					v.(func(int, unsafe.Pointer, unsafe.Pointer))(int(num), paths, flags)
				}
			})
		}
	})
}

// FSEvents event flags (FSEvents.h). The first group says events were lost
// or coalesced, or the root itself moved or was (un)mounted: such an event names
// no usable path, and the whole tree must be scanned.
const (
	fsEventsLost        = 0x01 | 0x02 | 0x04 | 0x08 | 0x20 | 0x40 | 0x80 // MustScanSubDirs, UserDropped, KernelDropped, EventIdsWrapped, RootChanged, Mount, Unmount
	fsEventsHistoryDone = 0x10
	fsEventsItemIsDir   = 0x20000

	// Only these CFRunLoopRunInMode results leave a usable loop.
	cfRunLoopTimedOut      = 3
	cfRunLoopHandledSource = 4
)

// watchDirectory calls changed with the paths, relative to dir, that an
// FSEvents callback names, or with nil when the callback can't say: lost or
// coalesced events (MustScanSubDirs, UserDropped, KernelDropped), the root
// moved (RootChanged) or a path outside the root. Unlike a dropped batch,
// a terminal run loop calls failed: no more events will arrive.
func watchRoot(ctx context.Context, dir string, changed func([]watchedPath), failed func(error)) (func(), string, error) {
	return watchDirectory(ctx, dir, changed, func() {
		if failed != nil {
			failed(nil)
		}
	})
}

func watchDirectory(ctx context.Context, dir string, changed func([]watchedPath), failed func()) (func(), string, error) {
	initMacEvents()
	if macEvents.err != nil {
		return nil, "polling", macEvents.err
	}
	return watchFSEvents(ctx, dir, changed, failed, macEvents.runLoop, macEvents.stopLoop)
}

func watchFSEvents(ctx context.Context, dir string, changed func([]watchedPath), failed func(), runLoop func(uintptr, float64, bool) int32, stopLoop func(uintptr)) (func(), string, error) {
	// FSEvents names paths as resolved, such as /private/var for /var.
	roots := []string{filepath.Clean(dir)}
	if resolved, e := filepath.EvalSymlinks(dir); e == nil && resolved != roots[0] {
		roots = append(roots, resolved)
	}
	handle := uintptr(macEvents.next.Add(1))
	macEvents.handlers.Store(handle, func(num int, paths, flags unsafe.Pointer) {
		changed(fsEventPaths(roots, num, paths, flags))
	})
	ready := make(chan error, 1)
	done := make(chan struct{})
	var loopMu sync.Mutex
	var loop uintptr
	var stopping atomic.Bool
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		defer close(done)
		defer macEvents.handlers.Delete(handle)
		p := macEvents.stringCreate(0, dir, 0x08000100)
		if p == 0 {
			ready <- errors.New("FSEvents path allocation failed")
			return
		}
		defer macEvents.release(p)
		values := []uintptr{p}
		array := macEvents.arrayCreate(0, unsafe.Pointer(&values[0]), 1, 0)
		runtime.KeepAlive(values)
		if array == 0 {
			ready <- errors.New("FSEvents paths allocation failed")
			return
		}
		defer macEvents.release(array)
		mode := macEvents.stringCreate(0, "kCFRunLoopDefaultMode", 0x08000100)
		defer macEvents.release(mode)
		contextValue := struct {
			version                            int64
			info, retain, release, description uintptr
		}{info: handle}
		stream := macEvents.create(0, macEvents.callback, unsafe.Pointer(&contextValue), array, ^uint64(0), 0.05, 2|4|16)
		runtime.KeepAlive(contextValue)
		if stream == 0 {
			ready <- errors.New("FSEvents stream creation failed")
			return
		}
		defer macEvents.streamRelease(stream)
		defer macEvents.invalidate(stream)
		loop = macEvents.getLoop()
		macEvents.schedule(stream, loop, mode)
		if !macEvents.start(stream) {
			ready <- errors.New("FSEvents stream start failed")
			return
		}
		defer macEvents.stop(stream)
		ready <- nil
		for !stopping.Load() {
			result := runLoop(mode, 60, true)
			if result != cfRunLoopTimedOut && result != cfRunLoopHandledSource {
				// Finished (no sources) and Stopped can return immediately.
				break
			}
		}
		loopMu.Lock()
		loop = 0
		loopMu.Unlock()
		if !stopping.Load() && ctx.Err() == nil {
			failed()
		}
	}()
	if e := <-ready; e != nil {
		<-done
		return nil, "polling", e
	}
	closeWatch := func() {
		stopping.Store(true)
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			loopMu.Lock()
			if loop != 0 {
				stopLoop(loop)
			}
			loopMu.Unlock()
			select {
			case <-done:
				return
			case <-tick.C:
			}
		}
	}
	go func() {
		select {
		case <-ctx.Done():
			closeWatch()
		case <-done:
		}
	}()
	return closeWatch, "FSEvents", nil
}

// fsEventPaths reads one callback's paths (char ** without
// kFSEventStreamCreateFlagUseCFTypes) and flags, or returns nil when any
// event can't name what changed.
func fsEventPaths(roots []string, num int, paths, flags unsafe.Pointer) []watchedPath {
	if num <= 0 || paths == nil || flags == nil {
		return nil
	}
	names := unsafe.Slice((**byte)(paths), num)
	kinds := unsafe.Slice((*uint32)(flags), num)
	out := make([]watchedPath, 0, num)
	for i := range num {
		if kinds[i] == fsEventsHistoryDone {
			continue
		}
		if kinds[i]&fsEventsLost != 0 {
			return nil
		}
		rel, ok := relativeTo(roots, strings.TrimSuffix(cString(names[i]), "/"))
		if !ok {
			return nil
		}
		out = append(out, watchedPath{Rel: rel, Dir: kinds[i]&fsEventsItemIsDir != 0})
	}
	return out
}

// relativeTo returns abs relative to the first root holding it. A
// case-insensitive volume may spell the root differently from dir.
func relativeTo(roots []string, abs string) (string, bool) {
	for _, root := range roots {
		if len(abs) == len(root) && strings.EqualFold(abs, root) {
			return ".", true
		}
		if len(abs) > len(root)+1 && abs[len(root)] == '/' && strings.EqualFold(abs[:len(root)], root) {
			return abs[len(root)+1:], true
		}
	}
	return "", false
}

func cString(p *byte) string {
	if p == nil {
		return ""
	}
	n := 0
	for *(*byte)(unsafe.Add(unsafe.Pointer(p), n)) != 0 {
		n++
	}
	return string(unsafe.Slice(p, n))
}
