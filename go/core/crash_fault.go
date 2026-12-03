package core

import (
	"errors"
	"sync"
)

// CrashFault is a controlled process-crash simulation used by conformance
// fault-injection probes. Unlike ordinary operational errors it must not be
// persisted as the operation's terminal failure: the process is treated as
// having died before it could write that terminal evidence.
type CrashFault struct {
	Point string
}

func (e *CrashFault) Error() string {
	if e == nil {
		return "sqlite crash fault"
	}
	return "sqlite crash fault: " + e.Point
}

// IsCrashFault reports whether err is or wraps a controlled crash fault.
func IsCrashFault(err error) bool {
	var fault *CrashFault
	return errors.As(err, &fault)
}

var crashFaultHookState struct {
	sync.RWMutex
	hook func(point string) error
}

// SetCrashFaultHook installs a process-local conformance fault hook and
// returns a restore function. Production code normally leaves this unset; the
// hook is invoked only at explicitly instrumented crash windows. It is
// mutex-protected so race-enabled tests can safely arm/disarm probes.
func SetCrashFaultHook(hook func(point string) error) func() {
	crashFaultHookState.Lock()
	previous := crashFaultHookState.hook
	crashFaultHookState.hook = hook
	crashFaultHookState.Unlock()
	return func() {
		crashFaultHookState.Lock()
		crashFaultHookState.hook = previous
		crashFaultHookState.Unlock()
	}
}

// FireCrashFaultPoint invokes the currently installed hook, if any.
func FireCrashFaultPoint(point string) error {
	crashFaultHookState.RLock()
	hook := crashFaultHookState.hook
	crashFaultHookState.RUnlock()
	if hook == nil {
		return nil
	}
	return hook(point)
}
