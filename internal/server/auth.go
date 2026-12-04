// Package server exposes the catalog over gRPC (see proto/charmego/v1).
package server

import (
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/fredcamps/charmego/internal/config"
	"github.com/fredcamps/charmego/internal/fsutil"
	"github.com/fredcamps/charmego/internal/store"
)

// Privilege is what a grant allows on a database. Each level includes the
// ones below it.
type Privilege uint8

// The privileges, weakest first.
const (
	PrivilegeRead  Privilege = iota + 1 // queries, listing and describing stores
	PrivilegeWrite                      // plus writes
	PrivilegeAdmin                      // plus creating and dropping stores
)

// Valid reports whether p is a known privilege.
func (p Privilege) Valid() bool { return p >= PrivilegeRead && p <= PrivilegeAdmin }

// AllDatabases is the grant target that covers every database, present and
// future.
const AllDatabases = "*"

// Password length limits, in bytes.
const (
	minPasswordLength = 8
	maxPasswordLength = 1024
)

// SessionTTL is how long a login token stays valid.
const SessionTTL = 12 * time.Hour

// AdminUser is the superuser created on first start.
const AdminUser = "admin"

var (
	// ErrUnauthenticated is returned for a wrong user or password, or a
	// missing, unknown or expired token.
	ErrUnauthenticated = errors.New("server: unauthenticated")
	// ErrPermissionDenied is returned when the caller lacks a grant.
	ErrPermissionDenied = errors.New("server: permission denied")
	// ErrLastSuperuser is returned when a change would leave no superuser.
	ErrLastSuperuser = errors.New("server: cannot remove the last superuser")
)

// User describes a user and their grants.
type User struct {
	Name      string
	Superuser bool
	// Grants maps a database name, or [AllDatabases], to a privilege.
	Grants map[string]Privilege
}

// Principal is an authenticated caller.
type Principal struct {
	Name  string
	token string
}

// hashIterations is the PBKDF2-SHA256 iteration count of new password
// hashes (OWASP 2023 recommendation). Tests lower it.
var hashIterations = 600_000

// passwordHash is a salted PBKDF2-SHA256 hash.
type passwordHash struct {
	Salt       []byte `json:"salt"`
	Iterations int    `json:"iterations"`
	Key        []byte `json:"key"`
}

func newPasswordHash(password string) (passwordHash, error) {
	h := passwordHash{Salt: make([]byte, 16), Iterations: hashIterations}
	rand.Read(h.Salt)
	key, err := pbkdf2.Key(sha256.New, password, h.Salt, h.Iterations, sha256.Size)
	h.Key = key
	return h, err
}

// matches reports, in constant time, whether password produces h.
func (h passwordHash) matches(password string) bool {
	key, err := pbkdf2.Key(sha256.New, password, h.Salt, h.Iterations, sha256.Size)
	return err == nil && subtle.ConstantTimeCompare(key, h.Key) == 1
}

// userEntry is a user as stored in the users file.
type userEntry struct {
	Superuser bool                 `json:"superuser,omitempty"`
	Password  passwordHash         `json:"password"`
	Grants    map[string]Privilege `json:"grants,omitempty"`
}

type session struct {
	user    string
	expires time.Time
}

// Auth holds users, their grants and their sessions.
//
// Specification:
//   - Users and grants are kept in one JSON file, replaced atomically on every
//     change; sessions live in memory only, so a restart logs everyone out.
//   - Passwords are stored as salted PBKDF2-SHA256 hashes, never in clear.
//   - Permission checks read the user's current grants, so a revoke or a
//     dropped user takes effect on the next call, not at the next login.
//   - At least one superuser always exists.
//
// Concurrency: safe for concurrent use.
type Auth struct {
	mu       sync.RWMutex
	path     string
	users    map[string]*userEntry
	sessions map[string]session
	now      func() time.Time
	// dummy is hashed for unknown users so Login takes the same time
	// whether or not the user exists.
	dummy passwordHash
}

// OpenAuth loads the users file at path. If it does not exist, it is created
// with one superuser, [AdminUser], whose password is adminPassword.
//
// Errors:
//   - [store.ErrInvalid] if the file is missing and adminPassword is not a
//     valid password, or the file is damaged.
//   - Any I/O error.
func OpenAuth(path, adminPassword string) (*Auth, error) {
	a := &Auth{path: path, users: map[string]*userEntry{}, sessions: map[string]session{}, now: time.Now}
	dummy, err := newPasswordHash("dummy password")
	if err != nil {
		return nil, err
	}
	a.dummy = dummy

	data, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if err := validatePassword(adminPassword); err != nil {
			return nil, fmt.Errorf("%w (initial %s password)", err, AdminUser)
		}
		hash, err := newPasswordHash(adminPassword)
		if err != nil {
			return nil, err
		}
		a.users[AdminUser] = &userEntry{Superuser: true, Password: hash}
		return a, a.save()
	case err != nil:
		return nil, fmt.Errorf("server: read users: %w", err)
	}
	if err := json.Unmarshal(data, &a.users); err != nil {
		return nil, fmt.Errorf("%w: users file %s: %w", store.ErrInvalid, path, err)
	}
	if !slices.ContainsFunc(slices.Collect(maps.Values(a.users)), func(u *userEntry) bool { return u != nil && u.Superuser }) {
		return nil, fmt.Errorf("%w: users file %s has no superuser", store.ErrInvalid, path)
	}
	return a, nil
}

// save writes the users file. The caller holds a.mu for writing.
func (a *Auth) save() error {
	data, err := json.MarshalIndent(a.users, "", "  ")
	if err != nil {
		return err
	}
	return fsutil.WriteFileAtomic(a.path, data)
}

// change applies op to the users and saves them; on error the users are
// restored.
func (a *Auth) change(op func() error) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	backup := cloneUsers(a.users)
	if err := op(); err != nil {
		a.users = backup
		return err
	}
	if err := a.save(); err != nil {
		a.users = backup
		return err
	}
	return nil
}

func cloneUsers(users map[string]*userEntry) map[string]*userEntry {
	out := make(map[string]*userEntry, len(users))
	for name, u := range users {
		c := *u
		c.Grants = maps.Clone(u.Grants)
		out[name] = &c
	}
	return out
}

func validatePassword(password string) error {
	if len(password) < minPasswordLength || len(password) > maxPasswordLength {
		return fmt.Errorf("%w: password must have %d-%d bytes", store.ErrInvalid, minPasswordLength, maxPasswordLength)
	}
	return nil
}

// --- Sessions ---

// Login checks name and password and starts a session.
//
// Errors:
//   - [ErrUnauthenticated] for an unknown user or a wrong password.
func (a *Auth) Login(name, password string) (token string, expires time.Time, err error) {
	a.mu.RLock()
	u := a.users[name]
	hash := a.dummy
	if u != nil {
		hash = u.Password
	}
	a.mu.RUnlock()
	if !hash.matches(password) || u == nil {
		return "", time.Time{}, ErrUnauthenticated
	}

	raw := make([]byte, 32)
	rand.Read(raw)
	token = hex.EncodeToString(raw)
	expires = a.now().Add(SessionTTL)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.users[name] == nil { // dropped meanwhile
		return "", time.Time{}, ErrUnauthenticated
	}
	a.sessions[token] = session{user: name, expires: expires}
	return token, expires, nil
}

// Authenticate returns the caller owning token.
//
// Errors:
//   - [ErrUnauthenticated] for an unknown or expired token.
func (a *Auth) Authenticate(token string) (Principal, error) {
	a.mu.RLock()
	s, ok := a.sessions[token]
	a.mu.RUnlock()
	if !ok || !a.now().Before(s.expires) {
		if ok {
			a.mu.Lock()
			delete(a.sessions, token)
			a.mu.Unlock()
		}
		return Principal{}, ErrUnauthenticated
	}
	return Principal{Name: s.user, token: token}, nil
}

// Logout ends p's session.
func (a *Auth) Logout(p Principal) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.sessions, p.token)
}

// endSessions ends every session of user except keep. The caller holds a.mu
// for writing.
func (a *Auth) endSessions(user, keep string) {
	for token, s := range a.sessions {
		if s.user == user && token != keep {
			delete(a.sessions, token)
		}
	}
}

// --- Permission checks ---

// IsSuperuser reports whether p is currently a superuser.
func (a *Auth) IsSuperuser(p Principal) bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	u := a.users[p.Name]
	return u != nil && u.Superuser
}

// Allowed reports whether p currently holds at least need on database db.
// Superusers hold every privilege.
func (a *Auth) Allowed(p Principal, db string, need Privilege) bool {
	return a.privilege(p, db) >= need
}

// privilege returns p's effective privilege on db, 0 if none.
func (a *Auth) privilege(p Principal, db string) Privilege {
	a.mu.RLock()
	defer a.mu.RUnlock()
	u := a.users[p.Name]
	switch {
	case u == nil:
		return 0
	case u.Superuser:
		return PrivilegeAdmin
	default:
		return max(u.Grants[db], u.Grants[AllDatabases])
	}
}

// --- User management (DCL) ---

// CreateUser adds a user.
//
// Errors:
//   - [store.ErrInvalid] for an invalid name or password.
//   - [store.ErrExists] if the name is taken.
func (a *Auth) CreateUser(name, password string, superuser bool) error {
	if err := config.ValidateName("user", name); err != nil {
		return fmt.Errorf("%w: %w", store.ErrInvalid, err)
	}
	if err := validatePassword(password); err != nil {
		return err
	}
	hash, err := newPasswordHash(password)
	if err != nil {
		return err
	}
	return a.change(func() error {
		if a.users[name] != nil {
			return fmt.Errorf("%w: user %q", store.ErrExists, name)
		}
		a.users[name] = &userEntry{Superuser: superuser, Password: hash}
		return nil
	})
}

// DropUser removes a user and ends their sessions.
//
// Errors:
//   - [store.ErrNotFound] if the user does not exist.
//   - [ErrLastSuperuser] if the user is the only superuser.
func (a *Auth) DropUser(name string) error {
	return a.change(func() error {
		u := a.users[name]
		if u == nil {
			return fmt.Errorf("%w: user %q", store.ErrNotFound, name)
		}
		if u.Superuser && a.superusers() == 1 {
			return ErrLastSuperuser
		}
		delete(a.users, name)
		a.endSessions(name, "")
		return nil
	})
}

// superusers counts the superusers. The caller holds a.mu.
func (a *Auth) superusers() int {
	n := 0
	for _, u := range a.users {
		if u.Superuser {
			n++
		}
	}
	return n
}

// ChangePassword sets a user's password and ends their sessions, except the
// one of keep (the caller's, when changing their own password).
//
// Errors:
//   - [store.ErrInvalid] for an invalid password.
//   - [store.ErrNotFound] if the user does not exist.
func (a *Auth) ChangePassword(name, password string, keep Principal) error {
	if err := validatePassword(password); err != nil {
		return err
	}
	hash, err := newPasswordHash(password)
	if err != nil {
		return err
	}
	return a.change(func() error {
		u := a.users[name]
		if u == nil {
			return fmt.Errorf("%w: user %q", store.ErrNotFound, name)
		}
		u.Password = hash
		a.endSessions(name, keep.token)
		return nil
	})
}

// Users returns every user, sorted by name.
func (a *Auth) Users() []User {
	a.mu.RLock()
	defer a.mu.RUnlock()
	users := make([]User, 0, len(a.users))
	for _, name := range slices.Sorted(maps.Keys(a.users)) {
		u := a.users[name]
		users = append(users, User{Name: name, Superuser: u.Superuser, Grants: maps.Clone(u.Grants)})
	}
	return users
}

// Grant sets user's privilege on db (a database name or [AllDatabases]),
// replacing any earlier one.
//
// Errors:
//   - [store.ErrInvalid] for an invalid database name or privilege.
//   - [store.ErrNotFound] if the user does not exist.
func (a *Auth) Grant(user, db string, p Privilege) error {
	if err := validateGrantTarget(db); err != nil {
		return err
	}
	if !p.Valid() {
		return fmt.Errorf("%w: unknown privilege %d", store.ErrInvalid, p)
	}
	return a.change(func() error {
		u := a.users[user]
		if u == nil {
			return fmt.Errorf("%w: user %q", store.ErrNotFound, user)
		}
		if u.Grants == nil {
			u.Grants = map[string]Privilege{}
		}
		u.Grants[db] = p
		return nil
	})
}

// Revoke removes user's grant on db.
//
// Errors:
//   - [store.ErrInvalid] for an invalid database name.
//   - [store.ErrNotFound] if the user does not exist or has no grant on db.
func (a *Auth) Revoke(user, db string) error {
	if err := validateGrantTarget(db); err != nil {
		return err
	}
	return a.change(func() error {
		u := a.users[user]
		if u == nil {
			return fmt.Errorf("%w: user %q", store.ErrNotFound, user)
		}
		if _, ok := u.Grants[db]; !ok {
			return fmt.Errorf("%w: user %q has no grant on %q", store.ErrNotFound, user, db)
		}
		delete(u.Grants, db)
		return nil
	})
}

// RevokeDatabase removes every grant on db, so a database created later
// with the same name does not inherit them. It returns the removed grants,
// by user, for [Auth.RestoreGrants].
func (a *Auth) RevokeDatabase(db string) (map[string]Privilege, error) {
	removed := map[string]Privilege{}
	err := a.change(func() error {
		for name, u := range a.users {
			if p, ok := u.Grants[db]; ok {
				removed[name] = p
				delete(u.Grants, db)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return removed, nil
}

// RestoreGrants gives back grants removed by [Auth.RevokeDatabase], to users
// that still exist and have no newer grant on db.
func (a *Auth) RestoreGrants(db string, grants map[string]Privilege) error {
	return a.change(func() error {
		for name, p := range grants {
			u := a.users[name]
			if u == nil {
				continue
			}
			if _, newer := u.Grants[db]; newer {
				continue
			}
			if u.Grants == nil {
				u.Grants = map[string]Privilege{}
			}
			u.Grants[db] = p
		}
		return nil
	})
}

func validateGrantTarget(db string) error {
	if db == AllDatabases {
		return nil
	}
	if err := config.ValidateName("database", db); err != nil {
		return fmt.Errorf("%w: %w", store.ErrInvalid, err)
	}
	return nil
}
