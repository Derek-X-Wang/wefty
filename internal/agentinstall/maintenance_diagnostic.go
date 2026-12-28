package agentinstall

import (
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
)

// MaintenanceObservation reports intent only. It grants no authority to retry,
// restore, clean or adopt anything from the retained catalog snapshot.
type MaintenanceObservation struct {
	Kind      string
	Operation string
}

// ReadMaintenanceDiagnostic reads the outside journal through an anchored data
// descriptor. It never locks or opens the active/archived catalog, so a pending
// operation remains visible while that directory is busy, renamed or absent.
// Maintenance's authority-bearing reader keeps its separate strict validation.
func (s Store) ReadMaintenanceDiagnostic() (*MaintenanceObservation, error) {
	if err := validateInstallationDirectory(s.Data); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	before, err := os.Lstat(s.Data)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(s.Data)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	held, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	actual, statErr := held.Stat()
	held.Close()
	if statErr != nil {
		return nil, statErr
	}
	after, err := os.Lstat(s.Data)
	if err != nil {
		return nil, err
	}
	if !os.SameFile(before, actual) || !os.SameFile(before, after) || after.Mode()&os.ModeSymlink != 0 || !owned(actual) || actual.Mode().Perm()&0022 != 0 || !owned(after) || after.Mode().Perm()&0022 != 0 {
		return nil, &VerificationRefusal{Message: "maintenance data directory changed during diagnostic read"}
	}
	var m Maintenance
	if err := readPrivate(root, MaintenanceFile, &m); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	if m.Version != 1 || m.Operation == "" || !slices.Contains([]string{"remove", "convert"}, m.Kind) || !validID(m.Catalog.Primary) || m.Device == 0 || m.Inode == 0 || quietCatalog(m.Catalog) != nil {
		return nil, &MaintenanceRefusal{Message: "invalid maintenance intent; retain installation evidence and repair the receipt"}
	}
	return &MaintenanceObservation{Kind: m.Kind, Operation: m.Operation}, nil
}

// ReadConvertedDiagnostic proves from retained evidence that a finished
// conversion retired exactly this primary. The archived catalog and its
// conversion audit must agree, with no active catalog or pending journal left.
// It takes no lock and writes nothing: the retired archive no longer changes.
// The audit's device and inode are not compared, because they fence an active
// rename and do not survive a restored or migrated home folder.
func (s Store) ReadConvertedDiagnostic(id string) (Catalog, error) {
	if !validID(id) {
		return Catalog{}, &MaintenanceRefusal{Message: "invalid converted generation identity"}
	}
	if err := validateInstallationDirectory(s.Data); err != nil {
		return Catalog{}, err
	}
	parent, err := os.OpenRoot(s.Data)
	if err != nil {
		return Catalog{}, err
	}
	defer parent.Close()
	for _, name := range []string{Directory, MaintenanceFile} {
		if _, err := parent.Lstat(name); err == nil {
			return Catalog{}, &MaintenanceRefusal{Message: "generation conversion is not finished: " + name + " remains"}
		} else if !errors.Is(err, os.ErrNotExist) {
			return Catalog{}, err
		}
	}
	name := "agent-generation-history-" + id
	before, err := parent.Lstat(name)
	if err != nil {
		return Catalog{}, err
	}
	archive, err := parent.OpenRoot(name)
	if err != nil {
		return Catalog{}, err
	}
	defer archive.Close()
	directory, err := archive.Open(".")
	if err != nil {
		return Catalog{}, err
	}
	held, statErr := directory.Stat()
	entries, readErr := directory.ReadDir(-1)
	directory.Close()
	if err := errors.Join(statErr, readErr); err != nil {
		return Catalog{}, err
	}
	if !privateInfo(before, 0700) || !privateInfo(held, 0700) || !os.SameFile(before, held) {
		return Catalog{}, &VerificationRefusal{Message: "converted generation history must be an unlinked private directory"}
	}
	catalog, err := s.read(archive)
	if err != nil {
		return Catalog{}, err
	}
	if err := quietCatalog(catalog); err != nil {
		return Catalog{}, err
	}
	if catalog.Primary != id {
		return Catalog{}, &MaintenanceRefusal{Message: "generation history snapshot differs from archive identity"}
	}
	audited := false
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "maintenance-") || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		var audit Maintenance
		if err := readPrivate(archive, entry.Name(), &audit); err != nil {
			return Catalog{}, err
		}
		if audit.Version != 1 || audit.Operation == "" || entry.Name() != "maintenance-"+digestBytes([]byte(audit.Operation))+".json" || audit.Kind != "convert" || !audit.Retired || !reflect.DeepEqual(audit.Catalog, catalog) {
			return Catalog{}, &MaintenanceRefusal{Message: "generation history lacks a matching conversion audit"}
		}
		audited = true
	}
	if !audited {
		return Catalog{}, &MaintenanceRefusal{Message: "generation history has no conversion audit"}
	}
	return catalog, nil
}
