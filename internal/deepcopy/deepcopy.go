// Package deepcopy copies values so that nothing changed through the copy
// changes the original.
package deepcopy

import "reflect"

// Of returns a deep copy of v: nested maps, slices and pointers are copied with
// what they hold. Functions and channels are shared, and so is what the
// unexported fields of a struct point at.
func Of[T any](v T) T {
	out := reflect.New(reflect.TypeFor[T]())
	out.Elem().Set(New(nil).Copy(reflect.ValueOf(&v).Elem()))
	copied, _ := reflect.TypeAssert[*T](out)
	return *copied
}

// Override copies a value its own way. It reports false for a value to copy as
// any other, and may call c for the values it holds.
type Override func(c *Copier, v reflect.Value) (reflect.Value, bool)

// Copier makes deep copies. Each pointer and map is copied once, so values that
// share one share its copy, and a cycle ends.
type Copier struct {
	override Override
	seen     map[copied]reflect.Value
}

// copied identifies a pointer or map already copied.
type copied struct {
	ptr uintptr
	typ reflect.Type
}

// New builds a Copier. override, when not nil, is asked first about every value.
func New(override Override) *Copier {
	return &Copier{override: override, seen: map[copied]reflect.Value{}}
}

// Copy returns a deep copy of v, of v's type. Functions and channels are
// shared, and so are the unexported fields of a struct, which are copied as
// the struct is.
func (c *Copier) Copy(v reflect.Value) reflect.Value {
	if c.override != nil {
		if out, ok := c.override(c, v); ok {
			return out
		}
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Map:
		return c.copyShared(v)
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		out := reflect.New(v.Type()).Elem()
		out.Set(c.Copy(v.Elem()))
		return out
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			out.Index(i).Set(c.Copy(v.Index(i)))
		}
		return out
	case reflect.Array:
		out := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			out.Index(i).Set(c.Copy(v.Index(i)))
		}
		return out
	case reflect.Struct:
		out := reflect.New(v.Type()).Elem()
		out.Set(v)
		for i := range v.NumField() {
			if field := out.Field(i); field.CanSet() {
				field.Set(c.Copy(v.Field(i)))
			}
		}
		return out
	default:
		return v
	}
}

// copyShared copies a pointer or a map once, so everything that shares it
// shares the copy.
func (c *Copier) copyShared(v reflect.Value) reflect.Value {
	if v.IsNil() {
		return v
	}
	key := copied{v.Pointer(), v.Type()}
	if done, ok := c.seen[key]; ok {
		return done
	}
	if v.Kind() == reflect.Pointer {
		out := reflect.New(v.Type().Elem())
		c.seen[key] = out
		out.Elem().Set(c.Copy(v.Elem()))
		return out
	}
	out := reflect.MakeMapWithSize(v.Type(), v.Len())
	c.seen[key] = out
	for it := v.MapRange(); it.Next(); {
		out.SetMapIndex(c.Copy(it.Key()), c.Copy(it.Value()))
	}
	return out
}
