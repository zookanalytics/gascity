//go:build windows

package events

import (
	"errors"
	"os"

	"github.com/gastownhall/gascity/internal/platform/livefile"
	"golang.org/x/sys/windows"
)

// errMirrorSymlink is openMirrorPath refusing a reparse point at the path.
var errMirrorSymlink = errors.New("the path is a symbolic link or other reparse point")

// openMirrorPath opens path, refusing a symbolic link or other reparse point
// at it. Windows has no O_NOFOLLOW, so the path is checked just before the
// open and again after it: the second check refuses the handle unless the
// path is still not a reparse point and names the very file the handle
// opened, so a link swapped in between the first check and the open is
// caught. checkOpened then refuses anything but a regular file.
func openMirrorPath(path string, flag int, perm os.FileMode) (*os.File, error) {
	if info, err := os.Lstat(path); err == nil && info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 {
		return nil, &os.PathError{Op: "open", Path: path, Err: errMirrorSymlink}
	}
	f, err := livefile.OpenFile(path, flag, perm)
	if err != nil {
		return nil, err
	}
	linfo, lerr := os.Lstat(path)
	hinfo, herr := f.Stat()
	if lerr != nil || herr != nil || linfo.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 || !os.SameFile(linfo, hinfo) {
		_ = f.Close()
		return nil, &os.PathError{Op: "open", Path: path, Err: errMirrorSymlink}
	}
	return f, nil
}

// isMirrorSymlinkRefusal reports whether err is openMirrorPath refusing a
// reparse point.
func isMirrorSymlinkRefusal(err error) bool {
	return errors.Is(err, errMirrorSymlink)
}

// mirrorLinkCount returns the hard-link count of the opened file f and
// whether it could be read.
func mirrorLinkCount(f *os.File, _ os.FileInfo) (uint64, bool) {
	var d windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &d); err != nil {
		return 0, false
	}
	return uint64(d.NumberOfLinks), true
}
