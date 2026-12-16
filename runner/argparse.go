package runner

import (
	"flag"
	"regexp"
	"slices"
	"strings"
)

// The runner reads its command line as Python's argparse reads it where the
// flag package reads it differently: what counts as an option rather than a
// value, and options that take any number of values.

// argparseNegativeNumberRE matches what argparse takes for a negative number,
// and so for a value, when no option looks like one.
var argparseNegativeNumberRE = regexp.MustCompile(`^-\.?\d`)

// argparseIsOption reports whether argparse reads arg as an option rather than
// as a value. known reports whether arg names one of the parser's options, in
// full, before an "=", or abbreviated; any other arg starting with "-" is an
// option too, unless it is "-" alone, looks like a negative number, or holds a
// space.
func argparseIsOption(arg string, known func(string) bool) bool {
	switch {
	case arg == "" || arg[0] != '-':
		return false
	case known(arg):
		return true
	case len(arg) == 1:
		return false
	case argparseNegativeNumberRE.MatchString(arg):
		return false
	case strings.Contains(arg, " "):
		return false
	default:
		return true
	}
}

// nargsFlag is an option that takes any number of values: each time it is
// given it replaces the values given before, and given with none it holds
// none, which is not the same as not being given.
type nargsFlag struct {
	given  bool
	values []string
}

func (n *nargsFlag) String() string { return strings.Join(n.values, " ") }

// Set records one value. The command line is rewritten before the flag set
// reads it, so each value arrives here on its own, after a reset.
func (n *nargsFlag) Set(v string) error {
	n.given = true
	n.values = append(n.values, v)
	return nil
}

// reset starts a new occurrence of the option.
func (n *nargsFlag) reset() {
	n.given = true
	n.values = nil
}

// takeNargsOptions takes the options that take any number of values out of
// arguments, recording them, and returns the arguments left for the flag set.
// Such an option, written --name or -name, takes the values that follow it up
// to the next option, or the one value after "=". The scan follows the flag
// set: it stops at "--" or at the first argument that is not a flag, and the
// value of a flag that takes one is passed over.
func takeNargsOptions(fs *flag.FlagSet, arguments []string, nargs map[string]*nargsFlag) []string {
	known := argparseOptions(fs)
	rest := make([]string, 0, len(arguments))
	for i := 0; i < len(arguments); i++ {
		arg := arguments[i]
		if arg == "--" || arg == "" || arg[0] != '-' || arg == "-" {
			return append(rest, arguments[i:]...)
		}
		name, value, hasValue := strings.Cut(strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-"), "=")
		if n, ok := nargs[name]; ok {
			n.reset()
			if hasValue {
				n.values = []string{value}
				continue
			}
			for i+1 < len(arguments) && !argparseIsOption(arguments[i+1], known) {
				i++
				n.values = append(n.values, arguments[i])
			}
			continue
		}
		rest = append(rest, arg)
		if f := fs.Lookup(name); f != nil && !hasValue && !isBoolFlag(f) && i+1 < len(arguments) {
			i++
			rest = append(rest, arguments[i])
		}
	}
	return rest
}

// argparseOptions reports whether an argument names one of the options of
// fs as argparse would declare them, a one-letter name as -n and a longer one
// as --name, beside -h and --help: in full, before an "=", as an abbreviation
// of a long option, or as a short option with its value attached.
func argparseOptions(fs *flag.FlagSet) func(string) bool {
	options := []string{"-h", "--help"}
	fs.VisitAll(func(f *flag.Flag) {
		if len(f.Name) == 1 {
			options = append(options, "-"+f.Name)
		} else {
			options = append(options, "--"+f.Name)
		}
	})
	return argparseKnown(options)
}

// argparseKnown reports whether an argument names one of options, written
// as argparse declares them: in full, before an "=", as an abbreviation of a
// long option, or as a short option with its value attached.
func argparseKnown(options []string) func(string) bool {
	return func(arg string) bool {
		if slices.Contains(options, arg) {
			return true
		}
		if before, _, found := strings.Cut(arg, "="); found && slices.Contains(options, before) {
			return true
		}
		if strings.HasPrefix(arg, "--") {
			prefix, _, _ := strings.Cut(arg, "=")
			return slices.ContainsFunc(options, func(o string) bool { return strings.HasPrefix(o, prefix) })
		}
		return len(arg) > 2 && slices.Contains(options, arg[:2])
	}
}

func isBoolFlag(f *flag.Flag) bool {
	b, ok := f.Value.(interface{ IsBoolFlag() bool })
	return ok && b.IsBoolFlag()
}
