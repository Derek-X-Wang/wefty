package workspaceblob

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const previewRawPayload = "a\r\n\x00\xff"

// References are computed from known fixture bytes, independently of the
// stored loose files. In particular the root reference is in the same map.
func previewFixture(t *testing.T, format ObjectFormat) (*Store, string, Tree, Blob, map[string]ObjectRef, scanLimits) {
	t.Helper()
	s, path := openTestStore(t, t.TempDir(), workspaceA, format)
	refs := make(map[string]ObjectRef)
	blob := func(body string) Blob {
		ref := reference(format, body)
		refs[ref.OID] = ref
		writeConfirmationObject(t, path, "blob", ref, body)
		return ref
	}
	tree := func(entries ...TreeEntry) Tree {
		body, err := encodeTree(format, entries)
		if err != nil {
			t.Fatal(err)
		}
		ref := treeReference(format, body)
		refs[ref.OID] = ObjectRef(ref)
		writeConfirmationObject(t, path, "tree", ObjectRef(ref), string(body))
		return ref
	}
	raw := blob(previewRawPayload)
	attrs := blob("raw-* text\n")
	relative := blob("run")
	absolute := blob("/outside")
	escape := blob("../outside")
	opaque := blob("\xff")
	empty := tree()
	shared := tree(
		TreeEntry{Name: "link", Mode: Symlink, OID: relative.OID},
		TreeEntry{Name: "run", Mode: Executable, OID: raw.OID},
	)
	nested := tree(TreeEntry{Name: "copy", Mode: Directory, OID: shared.OID})
	root := tree(
		TreeEntry{Name: ".gitattributes", Mode: File, OID: attrs.OID},
		TreeEntry{Name: "Dir", Mode: Directory, OID: shared.OID},
		TreeEntry{Name: "Readme", Mode: File, OID: raw.OID},
		TreeEntry{Name: "absolute", Mode: Symlink, OID: absolute.OID},
		TreeEntry{Name: "cafe\u0301", Mode: File, OID: raw.OID},
		TreeEntry{Name: "caf\u00e9", Mode: File, OID: raw.OID},
		TreeEntry{Name: "dir", Mode: File, OID: raw.OID},
		TreeEntry{Name: "empty", Mode: Directory, OID: empty.OID},
		TreeEntry{Name: "escape", Mode: Symlink, OID: escape.OID},
		TreeEntry{Name: "nest", Mode: Directory, OID: nested.OID},
		TreeEntry{Name: "opaque", Mode: Symlink, OID: opaque.OID},
		TreeEntry{Name: "raw-\xff", Mode: File, OID: raw.OID},
		TreeEntry{Name: "readme", Mode: File, OID: raw.OID},
	)
	limits := scanLimits{
		Paths: 19,
		Depth: 4,
		RawBytes: root.Size + nested.Size + 2*shared.Size + empty.Size +
			8*raw.Size + 2*relative.Size + attrs.Size + absolute.Size + escape.Size + opaque.Size,
	}
	return s, path, root, raw, refs, limits
}

// The report is deliberately a synthetic model. The case-sensitive target
// can preserve all names, but even that model reports the empty-directory and
// link fidelity gaps. The folded target has additional namespace refusals.
func TestSyntheticDestinationPreviewGolden(t *testing.T) {
	const sensitiveGolden = `case-sensitive-byte-preserving names unchanged=true round trip unchanged=false
the tree records raw file bytes, executable bits and opaque .gitattributes content
timestamps, owners and extended attributes are outside the tree format
".gitattributes" 100644 11 bytes
"Dir" 40000
"Dir/link" 120000 3 bytes -> "run" [relative target stays within root lexically (resolution unchecked)]
"Dir/run" 100755 5 bytes
"Readme" 100644 5 bytes
"absolute" 120000 8 bytes -> "/outside" [absolute link target]
"cafe\u0301" 100644 5 bytes
"caf\u00e9" 100644 5 bytes
"dir" 100644 5 bytes
"empty" 40000 [empty directory is omitted by Git capture]
"escape" 120000 10 bytes -> "../outside" [relative link target escapes root lexically]
"nest" 40000
"nest/copy" 40000
"nest/copy/link" 120000 3 bytes -> "run" [relative target stays within root lexically (resolution unchecked)]
"nest/copy/run" 100755 5 bytes
"opaque" 120000 1 bytes -> "\xff" [unsupported link target]
"raw-\xff" 100644 5 bytes
"readme" 100644 5 bytes
`
	const foldedGolden = `case-insensitive-nfc names unchanged=false round trip unchanged=false
the tree records raw file bytes, executable bits and opaque .gitattributes content
timestamps, owners and extended attributes are outside the tree format
".gitattributes" 100644 11 bytes
"Dir" 40000 [name collides with "dir"]
"Dir/link" 120000 3 bytes -> "run" [relative target stays within root lexically (resolution unchecked)]
"Dir/run" 100755 5 bytes
"Readme" 100644 5 bytes [name collides with "readme"]
"absolute" 120000 8 bytes -> "/outside" [absolute link target]
"cafe\u0301" 100644 5 bytes [name spelling changes under NFC] [name collides with "caf\u00e9"]
"caf\u00e9" 100644 5 bytes [name collides with "cafe\u0301"]
"dir" 100644 5 bytes [name collides with "Dir"]
"empty" 40000 [empty directory is omitted by Git capture]
"escape" 120000 10 bytes -> "../outside" [relative link target escapes root lexically]
"nest" 40000
"nest/copy" 40000
"nest/copy/link" 120000 3 bytes -> "run" [relative target stays within root lexically (resolution unchecked)]
"nest/copy/run" 100755 5 bytes
"opaque" 120000 1 bytes -> "\xff" [unsupported link target]
"raw-\xff" 100644 5 bytes [name is not valid UTF-8]
"readme" 100644 5 bytes [name collides with "Readme"]
`
	for _, format := range []ObjectFormat{SHA1, SHA256} {
		t.Run(string(format), func(t *testing.T) {
			s, _, root, raw, refs, limits := previewFixture(t, format)
			// Unreachable entries do not participate in the scan or limits.
			refs["unrelated"] = ObjectRef{}
			scan, err := s.scanTree(root.OID, refs, limits)
			if err != nil {
				t.Fatal(err)
			}
			if len(scan.paths) != limits.Paths || scan.rawBytes != limits.RawBytes {
				t.Fatalf("expanded count = %d paths, %d bytes; want %+v", len(scan.paths), scan.rawBytes, limits)
			}
			// Both previews reuse the same verified scan. Repeating the first
			// target also proves the folded preview didn't mutate it.
			for _, target := range []previewTarget{byteSensitive, foldedNFC, byteSensitive} {
				report, err := previewDestination(scan, target)
				if err != nil {
					t.Fatal(err)
				}
				var got strings.Builder
				fmt.Fprintf(&got, "%s names unchanged=%t round trip unchanged=%t\n", report.Target, report.NamesUnchanged, report.RoundTripUnchanged)
				for _, note := range report.Notes {
					fmt.Fprintln(&got, note)
				}
				for _, row := range report.Paths {
					fmt.Fprintf(&got, "%s %s", row.Path, row.Mode)
					if row.Mode != Directory {
						fmt.Fprintf(&got, " %d bytes", row.Ref.Size)
					}
					if row.Mode == Symlink {
						fmt.Fprintf(&got, " -> %s", row.LinkTarget)
					}
					for _, note := range row.Notes {
						fmt.Fprintf(&got, " [%s]", note)
					}
					got.WriteByte('\n')
					// Raw file bytes and the opaque attributes retain their
					// independently trusted identities, including under NFC.
					if row.Mode == File || row.Mode == Executable {
						want := raw
						if row.Path == `".gitattributes"` {
							want = reference(format, "raw-* text\n")
						}
						if row.Ref != want {
							t.Fatalf("%s reference = %+v; want %+v", row.Path, row.Ref, want)
						}
					}
				}
				want := sensitiveGolden
				if target == foldedNFC {
					want = foldedGolden
				}
				if got.String() != want {
					t.Fatalf("preview for %s:\n%s\nwant:\n%s", target, got.String(), want)
				}
			}
		})
	}
}

func TestSyntheticPreviewExpandedLimits(t *testing.T) {
	s, _, root, _, refs, limits := previewFixture(t, SHA256)
	for _, tc := range []struct {
		name  string
		short func(*scanLimits)
	}{
		{"paths", func(l *scanLimits) { l.Paths-- }},
		{"depth", func(l *scanLimits) { l.Depth-- }},
		{"bytes", func(l *scanLimits) { l.RawBytes-- }},
		{"zero paths", func(l *scanLimits) { l.Paths = 0 }},
		{"zero depth", func(l *scanLimits) { l.Depth = 0 }},
		{"zero bytes", func(l *scanLimits) { l.RawBytes = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			short := limits
			tc.short(&short)
			if scan, err := s.scanTree(root.OID, refs, short); scan != nil || !errors.Is(err, ErrInvalid) {
				t.Fatalf("scan with short limits = %+v, %v", scan, err)
			}
		})
	}
}

func TestSyntheticPreviewRejectsIncompleteReads(t *testing.T) {
	s, path, root, raw, refs, limits := previewFixture(t, SHA256)
	check := func(refs map[string]ObjectRef, want error) {
		t.Helper()
		if scan, err := s.scanTree(root.OID, refs, limits); scan != nil || !errors.Is(err, want) {
			t.Fatalf("scan = %+v, %v; want nil, %v", scan, err, want)
		}
	}
	check(map[string]ObjectRef{root.OID: ObjectRef(root)}, ErrInvalid)
	badRefs := maps.Clone(refs)
	delete(badRefs, root.OID)
	check(badRefs, ErrInvalid)
	badRefs = maps.Clone(refs)
	delete(badRefs, raw.OID)
	check(badRefs, ErrInvalid)
	wrong := raw
	wrong.OID = root.OID
	badRefs[raw.OID] = wrong
	check(badRefs, ErrInvalid)
	wrong = raw
	wrong.SHA256 = reference(SHA256, "wrong").SHA256
	badRefs[raw.OID] = wrong
	check(badRefs, ErrIntegrity)
	wrong = raw
	wrong.Size--
	badRefs[raw.OID] = wrong
	check(badRefs, ErrIntegrity)

	// The raw blob is shared by multiple paths. A missing, corrupt or foreign
	// object must fail the entire scan even after other paths were verified.
	name := objectPath(path, raw)
	good, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	check(refs, fs.ErrNotExist)
	for _, damaged := range [][]byte{
		good[:len(good)-1],
		append(append([]byte(nil), good...), 0),
		compressedObject(t, "blob 5\x00wrong"),
		compressedObject(t, "tree 5\x00"+previewRawPayload),
	} {
		if err := os.WriteFile(name, damaged, 0600); err != nil {
			t.Fatal(err)
		}
		check(refs, ErrIntegrity)
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	_, otherPath := openTestStore(t, filepath.Dir(filepath.Dir(path)), workspaceB, SHA256)
	writeConfirmationObject(t, otherPath, "blob", raw, previewRawPayload)
	check(refs, fs.ErrNotExist)
	if err := os.Symlink(objectPath(otherPath, raw), name); err != nil {
		t.Fatal(err)
	}
	check(refs, ErrIntegrity)
}
