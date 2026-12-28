package workspaceblob

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// These are synthetic slash-separated namespace models. Neither describes
// any actual OS or volume. The folded model stores NFC spelling, preserves
// case where possible, and compares NFC Unicode full case-folded names.
type previewTarget string

const (
	byteSensitive previewTarget = "case-sensitive-byte-preserving"
	foldedNFC     previewTarget = "case-insensitive-nfc"
)

type previewPath struct {
	Path       string // reversible Go ASCII-quoted path, including invalid UTF-8
	Mode       TreeMode
	Ref        ObjectRef
	LinkTarget string // quoted original link bytes, for links only
	Notes      []string
}

type destinationPreview struct {
	Target             previewTarget
	NamesUnchanged     bool
	RoundTripUnchanged bool
	Notes              []string
	Paths              []previewPath
}

// previewDestination is pure. NamesUnchanged answers the modeled destination
// namespace question. RoundTripUnchanged also accounts for known fidelity
// gaps and unsupported link shapes. It does not certify link resolution or a
// real filesystem. The Git representation preserves raw file bytes and the
// executable bit, but has no timestamps, owners or extended attributes;
// .gitattributes is treated as ordinary opaque content (no filters).
func previewDestination(tree *scannedTree, target previewTarget) (destinationPreview, error) {
	if tree == nil || len(tree.paths) == 0 || (target != byteSensitive && target != foldedNFC) {
		return destinationPreview{}, fmt.Errorf("%w: invalid preview input", ErrInvalid)
	}
	report := destinationPreview{
		Target: target, NamesUnchanged: true, RoundTripUnchanged: true,
		Notes: []string{
			"the tree records raw file bytes, executable bits and opaque .gitattributes content",
			"timestamps, owners and extended attributes are outside the tree format",
		},
	}
	type siblingKey struct{ parent, name string }
	first := make(map[siblingKey]int)
	fold := cases.Fold()
	for _, entry := range tree.paths {
		if entry.path == "" { // The root itself is an implicit container.
			continue
		}
		row := previewPath{Path: strconv.QuoteToASCII(entry.path), Mode: entry.mode, Ref: entry.ref}
		parent, name := "", entry.path
		if i := strings.LastIndexByte(entry.path, '/'); i >= 0 {
			parent, name = entry.path[:i], entry.path[i+1:]
		}
		nameKey := name
		if target == foldedNFC {
			if !utf8.ValidString(name) {
				row.Notes = append(row.Notes, "name is not valid UTF-8")
				report.NamesUnchanged = false
			} else {
				if !norm.NFC.IsNormalString(name) {
					row.Notes = append(row.Notes, "name spelling changes under NFC")
					report.NamesUnchanged = false
				}
				nameKey = norm.NFC.String(fold.String(norm.NFC.String(name)))
			}
		}
		// Compare immediate siblings, including directories and files. Once
		// siblings collide the whole tree is refused, including descendants;
		// no quadratic cross-product of colliding directory paths is needed.
		key := siblingKey{parent, nameKey}
		if previous, ok := first[key]; ok {
			other := &report.Paths[previous]
			row.Notes = append(row.Notes, "name collides with "+other.Path)
			other.Notes = append(other.Notes, "name collides with "+row.Path)
			report.NamesUnchanged = false
		} else {
			first[key] = len(report.Paths)
		}
		if entry.empty {
			row.Notes = append(row.Notes, "empty directory is omitted by Git capture")
			report.RoundTripUnchanged = false
		}
		if entry.mode == Symlink {
			row.LinkTarget = strconv.QuoteToASCII(entry.linkTarget)
			class := classifyLink(parent, entry.linkTarget)
			row.Notes = append(row.Notes, class)
			if class != relativeLink {
				report.RoundTripUnchanged = false
			}
		}
		report.Paths = append(report.Paths, row)
	}
	report.RoundTripUnchanged = report.RoundTripUnchanged && report.NamesUnchanged
	return report, nil
}

const relativeLink = "relative target stays within root lexically (resolution unchecked)"

// classifyLink considers only the original slash-separated target bytes. It
// never follows links or claims that a lexically contained target resolves.
func classifyLink(parent, target string) string {
	if target == "" || !utf8.ValidString(target) || strings.ContainsAny(target, "\x00\\:") {
		return "unsupported link target"
	}
	if strings.HasPrefix(target, "/") {
		return "absolute link target"
	}
	depth := 0
	if parent != "" {
		depth = strings.Count(parent, "/") + 1
	}
	for component := range strings.SplitSeq(target, "/") {
		switch component {
		case "", ".":
		case "..":
			if depth == 0 {
				return "relative link target escapes root lexically"
			}
			depth--
		default:
			depth++
		}
	}
	return relativeLink
}
