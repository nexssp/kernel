// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action

import (
	"reflect"
	"sync/atomic"
)

// builtActionCore holds the type-independent state of a BuiltAction so cold-path
// metadata, bindings, and AnyHook operations are compiled once instead of per
// (Req, Res) GC shape. Generic BuiltAction methods keep their nil-receiver
// checks before delegating here.
type builtActionCore struct {
	meta                *Meta
	drain               *DrainSupervisor
	anyHooks            atomic.Pointer[anyHookSet]
	bindings            []Binding
	historyErr          error
	trackExecutionStart bool
	resilienceApplied   bool
	validationErr       error
}

func (c *builtActionCore) metaName() string {
	if c == nil || c.meta == nil {
		return "<unnamed>"
	}
	return c.meta.Name
}

func (c *builtActionCore) anyHooksSnapshot() []AnyHook {
	if c == nil {
		return nil
	}
	set := c.anyHooks.Load()
	if set == nil {
		return nil
	}
	return set.hooks
}

// filterAnyHooks applies optional OnBuild predicates and returns the applicable
// hooks. It is shared by Build and AddAnyHook so both use the same filtering.
func filterAnyHooks(meta *Meta, reqType, resType reflect.Type, hooks []AnyHook) []AnyHook {
	if len(hooks) == 0 {
		return nil
	}
	applicable := make([]AnyHook, 0, len(hooks))
	for _, hook := range hooks {
		if hook.OnBuild != nil && !hook.OnBuild(meta, reqType, resType) {
			continue
		}
		applicable = append(applicable, hook)
	}
	return applicable
}

// addAnyHooks filters hooks by their optional OnBuild predicate and appends the
// applicable ones with a lock-free load/extend/CAS cycle so concurrent
// AddAnyHook calls stay safe without a coarse mutex on the hot path.
func addAnyHooks(set *atomic.Pointer[anyHookSet], meta *Meta, reqType, resType reflect.Type, hooks ...AnyHook) {
	applicable := filterAnyHooks(meta, reqType, resType, hooks)
	if len(applicable) == 0 {
		return
	}
	for {
		cur := set.Load()
		var next []AnyHook
		if cur == nil {
			next = append([]AnyHook(nil), applicable...)
		} else {
			next = make([]AnyHook, 0, len(cur.hooks)+len(applicable))
			next = append(next, cur.hooks...)
			next = append(next, applicable...)
		}
		if set.CompareAndSwap(cur, &anyHookSet{hooks: next}) {
			return
		}
	}
}
