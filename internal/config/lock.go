package config

import "errors"

// errRunning is what lockDir returns while another process holds the lock.
var errRunning = errors.New("another ee-database process is already running this sync")

// LockProfile locks one paired database's profile directory.
func LockProfile(key string) (func(), error) {
	p, err := ProfileDir(key)
	if err != nil {
		return nil, err
	}
	return lockDir(p)
}

// ProfileRunning reports whether a process is syncing this paired database.
func ProfileRunning(key string) (bool, error) {
	return held(LockProfile(key))
}

// HostRunning reports whether a 'host run' serves the pairing with this server.
func HostRunning(serverURL string) (bool, error) {
	return held(LockHostPairing(serverURL))
}

// held reads a lock attempt: refused because a process holds it, or taken —
// and given back at once.
func held(unlock func(), err error) (bool, error) {
	if errors.Is(err, errRunning) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	unlock()
	return false, nil
}
