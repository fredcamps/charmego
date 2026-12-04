package server

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fredcamps/charmego/internal/store"
)

const adminPassword = "admin-password"

func init() { hashIterations = 1_000 } // keep tests fast

func openTestAuth(t *testing.T) (*Auth, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "users.json")
	a, err := OpenAuth(path, adminPassword)
	if err != nil {
		t.Fatal(err)
	}
	return a, path
}

func login(t *testing.T, a *Auth, name, password string) Principal {
	t.Helper()
	token, _, err := a.Login(name, password)
	if err != nil {
		t.Fatalf("Login(%s): %v", name, err)
	}
	p, err := a.Authenticate(token)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestOpenAuth_bootstrap(t *testing.T) {
	a, path := openTestAuth(t)
	admin := login(t, a, AdminUser, adminPassword)
	if !a.IsSuperuser(admin) || !a.Allowed(admin, "any", PrivilegeAdmin) {
		t.Fatal("admin is not a superuser")
	}

	// Reopening keeps users; the admin password argument is ignored.
	b, err := OpenAuth(path, "")
	if err != nil {
		t.Fatal(err)
	}
	login(t, b, AdminUser, adminPassword)

	data, _ := os.ReadFile(path)
	if len(data) == 0 || bytes.Contains(data, []byte(adminPassword)) {
		t.Fatal("users file is empty or holds the clear password")
	}
}

func TestOpenAuth_errors(t *testing.T) {
	dir := t.TempDir()
	if _, err := OpenAuth(filepath.Join(dir, "users.json"), "short"); !errors.Is(err, store.ErrInvalid) {
		t.Fatalf("short admin password err = %v", err)
	}
	damaged := filepath.Join(dir, "damaged.json")
	os.WriteFile(damaged, []byte("{"), 0o600)
	if _, err := OpenAuth(damaged, adminPassword); !errors.Is(err, store.ErrInvalid) {
		t.Fatalf("damaged file err = %v", err)
	}
	noSuper := filepath.Join(dir, "nosuper.json")
	os.WriteFile(noSuper, []byte(`{"bob":{"password":{}}}`), 0o600)
	if _, err := OpenAuth(noSuper, adminPassword); !errors.Is(err, store.ErrInvalid) {
		t.Fatalf("no superuser err = %v", err)
	}
	if _, err := OpenAuth(dir, adminPassword); err == nil { // a directory
		t.Fatal("reading a directory succeeded")
	}
}

func TestAuth_sessions(t *testing.T) {
	a, _ := openTestAuth(t)
	if _, _, err := a.Login(AdminUser, "wrong-password"); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("wrong password err = %v", err)
	}
	if _, _, err := a.Login("nobody", adminPassword); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("unknown user err = %v", err)
	}
	if _, err := a.Authenticate("bogus"); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("bogus token err = %v", err)
	}

	p := login(t, a, AdminUser, adminPassword)
	a.Logout(p)
	if _, err := a.Authenticate(p.token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("after logout err = %v", err)
	}

	// Expiry.
	now := time.Now()
	a.now = func() time.Time { return now }
	token, expires, _ := a.Login(AdminUser, adminPassword)
	if !expires.Equal(now.Add(SessionTTL)) {
		t.Fatalf("expires = %v", expires)
	}
	a.now = func() time.Time { return expires }
	if _, err := a.Authenticate(token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("expired token err = %v", err)
	}
}

func TestAuth_users(t *testing.T) {
	a, path := openTestAuth(t)
	if err := a.CreateUser("bob", "bob-password", false); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, password string
		want           error
	}{
		{"bob", "bob-password", store.ErrExists},
		{"Bad Name", "bob-password", store.ErrInvalid},
		{"carol", "short", store.ErrInvalid},
	} {
		if err := a.CreateUser(tc.name, tc.password, false); !errors.Is(err, tc.want) {
			t.Errorf("CreateUser(%q) err = %v, want %v", tc.name, err, tc.want)
		}
	}

	bob := login(t, a, "bob", "bob-password")
	other := login(t, a, "bob", "bob-password")
	if a.IsSuperuser(bob) || a.Allowed(bob, "db", PrivilegeRead) {
		t.Fatal("new user has privileges")
	}

	// Changing a password keeps the caller's session only.
	if err := a.ChangePassword("bob", "new-password", bob); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Authenticate(bob.token); err != nil {
		t.Fatal("kept session ended")
	}
	if _, err := a.Authenticate(other.token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal("other session survived a password change")
	}
	login(t, a, "bob", "new-password")
	if err := a.ChangePassword("bob", "x", bob); !errors.Is(err, store.ErrInvalid) {
		t.Fatalf("short password err = %v", err)
	}
	if err := a.ChangePassword("nobody", "new-password", bob); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("unknown user err = %v", err)
	}

	users := a.Users()
	if len(users) != 2 || users[0].Name != AdminUser || users[1].Name != "bob" || !users[0].Superuser {
		t.Fatalf("Users = %+v", users)
	}

	// Dropping ends sessions; the last superuser stays.
	if err := a.DropUser("bob"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Authenticate(bob.token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal("dropped user's session survived")
	}
	if err := a.DropUser("bob"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("drop twice err = %v", err)
	}
	if err := a.DropUser(AdminUser); !errors.Is(err, ErrLastSuperuser) {
		t.Fatalf("drop last superuser err = %v", err)
	}
	a.CreateUser("root2", "root2-password", true)
	if err := a.DropUser(AdminUser); err != nil {
		t.Fatalf("drop one of two superusers: %v", err)
	}

	// Changes are persisted.
	b, err := OpenAuth(path, "")
	if err != nil {
		t.Fatal(err)
	}
	if users := b.Users(); len(users) != 1 || users[0].Name != "root2" {
		t.Fatalf("reloaded users = %+v", users)
	}
}

func TestAuth_grants(t *testing.T) {
	a, _ := openTestAuth(t)
	a.CreateUser("bob", "bob-password", false)
	bob := login(t, a, "bob", "bob-password")

	if err := a.Grant("bob", "sales", PrivilegeWrite); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		db   string
		need Privilege
		want bool
	}{
		{"sales", PrivilegeRead, true},
		{"sales", PrivilegeWrite, true},
		{"sales", PrivilegeAdmin, false},
		{"hr", PrivilegeRead, false},
	} {
		if got := a.Allowed(bob, tc.db, tc.need); got != tc.want {
			t.Errorf("Allowed(%s, %d) = %v", tc.db, tc.need, got)
		}
	}

	// A wildcard grant covers every database; the stronger grant wins.
	a.Grant("bob", AllDatabases, PrivilegeRead)
	if !a.Allowed(bob, "hr", PrivilegeRead) || !a.Allowed(bob, "sales", PrivilegeWrite) {
		t.Fatal("wildcard grant not applied")
	}

	for _, tc := range []struct {
		user, db string
		p        Privilege
		want     error
	}{
		{"nobody", "sales", PrivilegeRead, store.ErrNotFound},
		{"bob", "Bad", PrivilegeRead, store.ErrInvalid},
		{"bob", "sales", 0, store.ErrInvalid},
		{"bob", "sales", 9, store.ErrInvalid},
	} {
		if err := a.Grant(tc.user, tc.db, tc.p); !errors.Is(err, tc.want) {
			t.Errorf("Grant(%s, %s, %d) err = %v, want %v", tc.user, tc.db, tc.p, err, tc.want)
		}
	}

	if err := a.Revoke("bob", AllDatabases); err != nil {
		t.Fatal(err)
	}
	if a.Allowed(bob, "hr", PrivilegeRead) {
		t.Fatal("revoke not applied")
	}
	for _, tc := range []struct {
		user, db string
		want     error
	}{
		{"bob", AllDatabases, store.ErrNotFound},
		{"nobody", "sales", store.ErrNotFound},
		{"bob", "Bad", store.ErrInvalid},
	} {
		if err := a.Revoke(tc.user, tc.db); !errors.Is(err, tc.want) {
			t.Errorf("Revoke(%s, %s) err = %v, want %v", tc.user, tc.db, err, tc.want)
		}
	}

	a.CreateUser("carol", "carol-password", false)
	a.Grant("carol", "sales", PrivilegeAdmin)
	removed, err := a.RevokeDatabase("sales")
	if err != nil {
		t.Fatal(err)
	}
	if len(removed) != 2 || removed["bob"] != PrivilegeWrite || removed["carol"] != PrivilegeAdmin {
		t.Fatalf("removed = %v", removed)
	}
	if a.Allowed(bob, "sales", PrivilegeRead) {
		t.Fatal("RevokeDatabase left a grant")
	}

	// Restoring skips dropped users and users granted again meanwhile.
	a.DropUser("carol")
	a.Grant("bob", "sales", PrivilegeRead)
	removed["ghost"] = PrivilegeAdmin
	if err := a.RestoreGrants("sales", removed); err != nil {
		t.Fatal(err)
	}
	if !a.Allowed(bob, "sales", PrivilegeRead) || a.Allowed(bob, "sales", PrivilegeWrite) {
		t.Fatal("RestoreGrants replaced a newer grant")
	}
	a.Revoke("bob", "sales")
	if err := a.RestoreGrants("sales", map[string]Privilege{"bob": PrivilegeWrite}); err != nil {
		t.Fatal(err)
	}
	if !a.Allowed(bob, "sales", PrivilegeWrite) {
		t.Fatal("RestoreGrants did not restore")
	}
	if _, err := a.RevokeDatabase("sales"); err != nil {
		t.Fatal(err)
	}
	if a.Allowed(Principal{Name: "ghost"}, "sales", PrivilegeRead) {
		t.Fatal("unknown principal allowed")
	}
}

func TestAuth_saveFailureRollsBack(t *testing.T) {
	a, path := openTestAuth(t)
	os.Remove(path)
	os.Mkdir(path, 0o700) // the users file can no longer be replaced
	if err := a.CreateUser("bob", "bob-password", false); err == nil {
		t.Fatal("CreateUser succeeded without saving")
	}
	if users := a.Users(); len(users) != 1 {
		t.Fatalf("users after failed save = %+v", users)
	}
}
