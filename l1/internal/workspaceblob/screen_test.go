package workspaceblob

import (
	"os"
	"strings"
	"testing"
)

func TestScreenCompleteTreeReferences(t *testing.T) {
	for _, tc := range []struct {
		label string
		name  string
		mode  TreeMode
		body  string
		want  error
	}{
		{"ordinary", "notes.txt", File, "synthetic notes\n", nil},
		{"filename", ".env", File, "synthetic notes", ErrSuspectedCredential},
		{"indicator", "notes.txt", File, "-----BEGIN PRIVATE KEY-----\nSynthetic marker only\n", ErrSuspectedCredential},
		{"unsupported mode", "link", Symlink, "notes.txt", ErrScreeningIncomplete},
		{"unsupported content", "notes.txt", File, "synthetic\x00text", ErrScreeningIncomplete},
		{"over text cap", "notes.txt", File, strings.Repeat("a", maxScreenedTextBytes+1), ErrScreeningIncomplete},
	} {
		t.Run(tc.label, func(t *testing.T) {
			s, path := openTestStore(t, t.TempDir(), workspaceA, SHA256)
			blob := reference(SHA256, tc.body)
			stored := writeConfirmationObject(t, path, "blob", blob, tc.body)
			body, err := encodeTree(SHA256, []TreeEntry{{Name: tc.name, Mode: tc.mode, OID: blob.OID}})
			if err != nil {
				t.Fatal("fixture tree did not encode")
			}
			root := treeReference(SHA256, body)
			stored += writeConfirmationObject(t, path, "tree", ObjectRef(root), string(body))
			refs := map[string]ObjectRef{blob.OID: blob}
			limits := ConfirmationLimits{Depth: 2, Objects: 2, Entries: 1, RawBytes: root.Size + blob.Size, StoredBytes: stored}
			if err := s.CheckCompleteTreeReferences(root, refs, limits); err != nil {
				t.Fatal("synthetic fixture failed pure integrity")
			}
			if err := s.ScreenCompleteTreeReferences(root, refs, limits); err != tc.want {
				t.Fatal("unexpected screening outcome")
			}
			if tc.want != nil {
				return
			}
			for _, reduce := range []func(*ConfirmationLimits){
				func(l *ConfirmationLimits) { l.Depth-- },
				func(l *ConfirmationLimits) { l.Objects-- },
				func(l *ConfirmationLimits) { l.Entries-- },
				func(l *ConfirmationLimits) { l.RawBytes-- },
				func(l *ConfirmationLimits) { l.StoredBytes-- },
			} {
				short := limits
				reduce(&short)
				if err := s.ScreenCompleteTreeReferences(root, refs, short); err != ErrScreeningIncomplete {
					t.Fatal("screening did not refuse reduced bounds")
				}
			}
			if err := s.ScreenCompleteTreeReferences(root, nil, limits); err != ErrScreeningIncomplete {
				t.Fatal("screening did not refuse unknown references")
			}
			if err := os.Remove(objectPath(path, blob)); err != nil {
				t.Fatal("could not remove synthetic object")
			}
			if err := s.ScreenCompleteTreeReferences(root, refs, limits); err != ErrScreeningIncomplete {
				t.Fatal("screening did not refuse unreadable object")
			}
		})
	}
}
