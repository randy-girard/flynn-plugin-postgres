package postgres

import (
	"fmt"
	"strings"
)

// ValidDatabaseName is a CREATE DATABASE name: letters, digits, underscore,
// not a reserved catalog name. This is a logical database on one instance,
// not a new Flynn resource.
func ValidDatabaseName(name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return fmt.Errorf("database name is required")
	}
	if !isolationIdentOK(name) {
		return fmt.Errorf("database name must be letters, digits, and underscores")
	}
	if name[0] >= '0' && name[0] <= '9' {
		return fmt.Errorf("database name cannot start with a digit")
	}
	switch strings.ToLower(name) {
	case "postgres", "template0", "template1":
		return fmt.Errorf("%s is a reserved database name", name)
	}
	return nil
}

func isolationIdentOK(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c == '_' {
			continue
		}
		return false
	}
	return true
}

// ConnectIsolationSQL revokes PUBLIC CONNECT on the instance, then grants the
// app role CONNECT only on its database. postgres and template1 stay reachable
// for the OS superuser (CONNECT is not checked for superusers).
//
// A database made after bootstrap starts with the default ACL, which lets
// PUBLIC connect. Every start therefore sweeps pg_database: each other
// database that accepts connections loses PUBLIC CONNECT, and its owner and
// the instance login keep CONNECT so backups still reach it.
func ConnectIsolationSQL(user, db string) (string, error) {
	user = strings.TrimSpace(user)
	db = strings.TrimSpace(db)
	if !isolationIdentOK(user) || !isolationIdentOK(db) {
		return "", fmt.Errorf("postgres isolation identifiers must be alphanumeric")
	}
	return fmt.Sprintf(
		"REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;\n"+
			"REVOKE CONNECT ON DATABASE template1 FROM PUBLIC;\n"+
			"REVOKE CONNECT ON DATABASE %s FROM PUBLIC;\n"+
			"GRANT CONNECT ON DATABASE %s TO %s;\n"+
			"DO $flynn_isolation$\n"+
			"DECLARE d record;\n"+
			"BEGIN\n"+
			"  FOR d IN SELECT datname, pg_get_userbyid(datdba) AS owner FROM pg_database\n"+
			"      WHERE datallowconn AND datname NOT IN ('postgres', 'template1') LOOP\n"+
			"    EXECUTE format('REVOKE CONNECT ON DATABASE %%I FROM PUBLIC', d.datname);\n"+
			"    EXECUTE format('GRANT CONNECT ON DATABASE %%I TO %%I', d.datname, d.owner);\n"+
			"    EXECUTE format('GRANT CONNECT ON DATABASE %%I TO %s', d.datname);\n"+
			"  END LOOP;\n"+
			"END\n"+
			"$flynn_isolation$;\n",
		db, db, user, user,
	), nil
}

// CreateDatabaseSQL is CREATE DATABASE for a validated logical database name,
// followed by the statements that close it to PUBLIC. A new database gets the
// default ACL, which lets every role on the instance connect. Run each
// statement on its own: CREATE DATABASE cannot share a multi-statement string.
// The creating login owns the database and keeps CONNECT.
func CreateDatabaseSQL(name string) ([]string, error) {
	if err := ValidDatabaseName(name); err != nil {
		return nil, err
	}
	return createDatabaseSQL(name), nil
}

// RecreateDatabaseSQL is CreateDatabaseSQL for a name that a server has: it keeps
// the capital letters, which postgres makes small without the quotes.
func RecreateDatabaseSQL(name string) ([]string, error) {
	if err := ValidDatabaseName(name); err != nil {
		return nil, err
	}
	return createDatabaseSQL(`"` + name + `"`), nil
}

func createDatabaseSQL(ident string) []string {
	return []string{
		"CREATE DATABASE " + ident,
		"REVOKE CONNECT ON DATABASE " + ident + " FROM PUBLIC",
		"GRANT CONNECT ON DATABASE " + ident + " TO CURRENT_USER",
	}
}

// ValidUserName is a CREATE ROLE name: letters, digits, underscore.
func ValidUserName(name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return fmt.Errorf("user name is required")
	}
	if !isolationIdentOK(name) {
		return fmt.Errorf("user name must be letters, digits, and underscores")
	}
	if name[0] >= '0' && name[0] <= '9' {
		return fmt.Errorf("user name cannot start with a digit")
	}
	lower := strings.ToLower(name)
	if lower == "postgres" || strings.HasPrefix(lower, "pg_") {
		return fmt.Errorf("%s is a reserved role name", name)
	}
	return nil
}

func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// CreateUserSQL is CREATE ROLE LOGIN for a validated application user.
func CreateUserSQL(name, password string) (string, error) {
	if err := ValidUserName(name); err != nil {
		return "", err
	}
	if ReservedReaderName(name) {
		return "", fmt.Errorf("%s is reserved for a follower's login", name)
	}
	if strings.TrimSpace(password) == "" {
		return "", fmt.Errorf("password is required")
	}
	if strings.ContainsRune(password, 0) {
		return "", fmt.Errorf("invalid password")
	}
	return fmt.Sprintf(
		"CREATE ROLE %s LOGIN PASSWORD %s CONNECTION LIMIT 20 NOSUPERUSER NOCREATEDB NOCREATEROLE",
		name, quoteLiteral(password),
	), nil
}

// GrantUserDatabaseSQL lets the role connect to one logical database.
func GrantUserDatabaseSQL(name, database string) (string, error) {
	if err := ValidUserName(name); err != nil {
		return "", err
	}
	if err := ValidDatabaseName(database); err != nil {
		return "", err
	}
	return fmt.Sprintf("GRANT CONNECT, TEMPORARY ON DATABASE %s TO %s", database, name), nil
}

// GrantUserSchemaSQL is run inside the target database after CREATE ROLE.
func GrantUserSchemaSQL(name string) (string, error) {
	if err := ValidUserName(name); err != nil {
		return "", err
	}
	return fmt.Sprintf(
		"GRANT USAGE, CREATE ON SCHEMA public TO %s;\n"+
			"GRANT ALL ON ALL TABLES IN SCHEMA public TO %s;\n"+
			"GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO %s;\n"+
			"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO %s;\n"+
			"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO %s",
		name, name, name, name, name,
	), nil
}

// DropUserSQL removes a login role created from the dashboard.
func DropUserSQL(name string) (string, error) {
	if err := ValidUserName(name); err != nil {
		return "", err
	}
	return "DROP ROLE IF EXISTS " + name, nil
}

// DropOwnedSQL drops objects and privileges the role holds in the current database.
func DropOwnedSQL(name string) (string, error) {
	if err := ValidUserName(name); err != nil {
		return "", err
	}
	return "DROP OWNED BY " + name + " CASCADE", nil
}

// RevokeUserDatabaseSQL removes CONNECT/TEMPORARY granted at CREATE user time.
func RevokeUserDatabaseSQL(name, database string) (string, error) {
	if err := ValidUserName(name); err != nil {
		return "", err
	}
	if err := ValidDatabaseName(database); err != nil {
		return "", err
	}
	return fmt.Sprintf("REVOKE ALL ON DATABASE %s FROM %s", database, name), nil
}

// CleanupUserSQL revokes grants the instance login made to name, then drops
// objects that role owns. DROP OWNED BY another role requires membership, so
// this grants the role to CURRENT_USER first.
func CleanupUserSQL(name string) (string, error) {
	if err := ValidUserName(name); err != nil {
		return "", err
	}
	return fmt.Sprintf(
		"ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON TABLES FROM %s;\n"+
			"ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON SEQUENCES FROM %s;\n"+
			"REVOKE ALL ON SCHEMA public FROM %s;\n"+
			"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM %s;\n"+
			"REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM %s;\n"+
			"GRANT %s TO CURRENT_USER;\n"+
			"DROP OWNED BY %s CASCADE",
		name, name, name, name, name, name, name), nil
}

// AdminPrivilegesSQL lets the instance login CREATE DATABASE and CREATE ROLE
// so the plugin API can manage logical databases and users over TCP. It also
// joins pg_read_all_data so the backup's pg_dump reads tables owned by other
// roles instead of failing on permission denied.
func AdminPrivilegesSQL(user string) (string, error) {
	user = strings.TrimSpace(user)
	if !isolationIdentOK(user) {
		return "", fmt.Errorf("postgres isolation identifiers must be alphanumeric")
	}
	return fmt.Sprintf("ALTER ROLE %s CREATEDB CREATEROLE; GRANT pg_read_all_data TO %s;", user, user), nil
}

// readerPasswordOK keeps a reader password safe inside a quoted literal in a
// DO block: plugin-generated passwords are letters, digits and underscores.
func readerPasswordOK(p string) bool {
	return p != "" && isolationIdentOK(p)
}

// FollowerReaderRoleSQL creates a follower's own login on the leader, or
// resets its password when the role already exists (a retried follow). The
// role is a plain login with no attributes; reads come from
// FollowerReaderGrantSQL. Streaming replication copies it to the follower.
func FollowerReaderRoleSQL(name, password string) (string, error) {
	if err := ValidUserName(name); err != nil {
		return "", err
	}
	if !readerPasswordOK(password) {
		return "", fmt.Errorf("reader password must be letters, digits, and underscores")
	}
	return fmt.Sprintf(
		"DO $flynn_reader$\n"+
			"BEGIN\n"+
			"  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = %s) THEN\n"+
			"    ALTER ROLE %s LOGIN PASSWORD %s;\n"+
			"  ELSE\n"+
			"    CREATE ROLE %s LOGIN PASSWORD %s CONNECTION LIMIT 20 NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;\n"+
			"  END IF;\n"+
			"END\n"+
			"$flynn_reader$",
		quoteLiteral(name), name, quoteLiteral(password), name, quoteLiteral(password),
	), nil
}

// AppPasswordSQL changes the password of the app role that runs it. Every role
// may change its own.
func AppPasswordSQL(name, password string) (string, error) {
	if !isolationIdentOK(name) {
		return "", fmt.Errorf("app role must be letters, digits, and underscores")
	}
	if !readerPasswordOK(password) {
		return "", fmt.Errorf("app password must be letters, digits, and underscores")
	}
	return fmt.Sprintf("ALTER ROLE %s PASSWORD %s", name, quoteLiteral(password)), nil
}

// FollowerReaderGrantSQL is run inside each leader database. It grants read
// on what exists now and, through default privileges, on what the leader's
// app role (owner) creates later. It never grants a write privilege.
func FollowerReaderGrantSQL(name, owner string) (string, error) {
	if err := ValidUserName(name); err != nil {
		return "", err
	}
	if !isolationIdentOK(owner) {
		return "", fmt.Errorf("owner role must be letters, digits, and underscores")
	}
	return fmt.Sprintf(
		"GRANT USAGE ON SCHEMA public TO %[1]s;\n"+
			"GRANT SELECT ON ALL TABLES IN SCHEMA public TO %[1]s;\n"+
			"GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO %[1]s;\n"+
			"ALTER DEFAULT PRIVILEGES FOR ROLE %[2]s IN SCHEMA public GRANT SELECT ON TABLES TO %[1]s;\n"+
			"ALTER DEFAULT PRIVILEGES FOR ROLE %[2]s IN SCHEMA public GRANT SELECT ON SEQUENCES TO %[1]s",
		name, owner,
	), nil
}

// GrantReaderDatabaseSQL lets the reader connect to one leader database.
func GrantReaderDatabaseSQL(name, database string) (string, error) {
	if err := ValidUserName(name); err != nil {
		return "", err
	}
	if err := ValidDatabaseName(database); err != nil {
		return "", err
	}
	return fmt.Sprintf("GRANT CONNECT ON DATABASE %s TO %s", database, name), nil
}

// FollowerReaderOwnersSQL is run inside a database by the instance's app role,
// after FollowerReaderGrantSQL. It lets every follower's login read what the
// roles that the app role manages (the dashboard users) have in public and make
// there later. Nothing happens without followers.
func FollowerReaderOwnersSQL() string {
	return readerOwnersSQL("rolname ~ '^ro_[0-9a-f]{16}$'", "GRANT SELECT", "TO")
}

// RevokeReaderOwnersSQL takes back what FollowerReaderOwnersSQL gave to name.
// PostgreSQL does not drop a role that still has privileges.
func RevokeReaderOwnersSQL(name string) (string, error) {
	if !ReservedReaderName(name) {
		return "", fmt.Errorf("%q is not the login of a follower", name)
	}
	return readerOwnersSQL("rolname = '"+strings.ToLower(strings.TrimSpace(name))+"'", "REVOKE ALL", "FROM"), nil
}

// readerOwnersSQL changes what the selected follower logins may do with the
// tables of the roles that the app role manages. Only a table's owner can do
// that, so the app role is a member of each owner for the length of the
// statement; its own rights stay what they were. An owner that cannot be
// granted, such as one that is itself a member of the app role, is left out
// with a warning. A lock_timeout ends the statement. The fixed order keeps two
// of these from blocking each other.
func readerOwnersSQL(readers, change, toFrom string) string {
	return strings.NewReplacer("<readers>", readers, "<change>", change, "<to>", toFrom).Replace(`DO $flynn_readers$
DECLARE
  o record; r name; t name; joined boolean;
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE <readers>) THEN
    RETURN;
  END IF;
  FOR o IN
    SELECT u.oid, u.rolname FROM pg_roles u JOIN pg_auth_members m ON m.roleid = u.oid
    WHERE m.member = (SELECT oid FROM pg_roles WHERE rolname = current_user)
      AND m.admin_option AND u.rolname !~ '^(pg_|ro_[0-9a-f]{16}$)'
    ORDER BY u.oid
  LOOP
    BEGIN
      joined := NOT pg_has_role(o.oid, 'USAGE');
      IF joined THEN
        EXECUTE format('GRANT %I TO CURRENT_USER', o.rolname);
      END IF;
      FOR r IN SELECT f.rolname FROM pg_roles f WHERE <readers> ORDER BY f.oid LOOP
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public <change> ON TABLES <to> %I', o.rolname, r);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public <change> ON SEQUENCES <to> %I', o.rolname, r);
        FOR t IN
          SELECT relname FROM pg_class
          WHERE relnamespace = 'public'::regnamespace AND relowner = o.oid AND relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
          ORDER BY oid
        LOOP
          EXECUTE format('<change> ON TABLE public.%I <to> %I', t, r);
        END LOOP;
      END LOOP;
      IF joined THEN
        EXECUTE format('REVOKE %I FROM CURRENT_USER', o.rolname);
      END IF;
    EXCEPTION WHEN lock_not_available THEN
      RAISE; -- The caller tries again.
    WHEN OTHERS THEN
      RAISE WARNING 'followers and the tables of %: %', o.rolname, SQLERRM;
    END;
  END LOOP;
END
$flynn_readers$`)
}
