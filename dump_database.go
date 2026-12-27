package postgres

import (
	"regexp"
	"slices"
	"strings"
)

// A dump of a database has its encoding, its collation and its settings (ALTER
// DATABASE ... SET) too, in entries that pg_restore leaves out unless it creates the
// database under its old name (--create).

// PgRestoreDatabaseListCommand is PgRestoreListCommand with these entries.
func PgRestoreDatabaseListCommand(archive string) PGCommand {
	return PGCommand{Args: []string{"pg_restore", "--create", "-l", archive}}
}

// PgRestoreDatabaseCommand writes the SQL of these entries (list is their
// DatabaseTOCList) to the file out.
func PgRestoreDatabaseCommand(archive, list, out string) PGCommand {
	return PGCommand{Args: []string{"pg_restore", "--create", "-L", list, "-f", out, archive}}
}

// DatabaseTOCList keeps only these entries of a PgRestoreDatabaseListCommand
// listing.
func DatabaseTOCList(toc string) string {
	var b strings.Builder
	for _, line := range strings.Split(toc, "\n") {
		if strings.HasPrefix(line, ";") {
			continue
		}
		if slices.ContainsFunc([]string{"DATABASE - ", "DATABASE PROPERTIES - ", "COMMENT - DATABASE "}, func(desc string) bool { return tocDescribes(line, desc) }) {
			b.WriteString(line)
			b.WriteString("\n")
		}
	}
	return b.String()
}

// DumpDatabase is what a dump has about the database itself.
type DumpDatabase struct {
	// Options are those of CREATE DATABASE: the encoding and the collation.
	Options string
	// Login is the one of the source.
	Login string
	// Users have a setting of their own for this database, which is not in
	// Settings. A new resource does not have them.
	Users    []string
	settings []databaseSetting
}

// databaseSetting is a statement without the name of the database.
type databaseSetting struct{ before, after string }

var (
	createDatabaseRE  = regexp.MustCompile(`(?s)^CREATE DATABASE ` + sqlIdent + ` WITH TEMPLATE = template0 (.+)$`)
	databaseOwnerRE   = regexp.MustCompile(`^ALTER DATABASE ` + sqlIdent + ` OWNER TO ` + sqlIdent + `$`)
	alterDatabaseRE   = regexp.MustCompile(`(?s)^ALTER DATABASE ` + sqlIdent + ` ((?:SET|CONNECTION LIMIT|IS_TEMPLATE) .+)$`)
	commentDatabaseRE = regexp.MustCompile(`(?s)^COMMENT ON DATABASE ` + sqlIdent + ` (IS .+)$`)
	userSettingRE     = regexp.MustCompile(`(?s)^ALTER ROLE ` + sqlIdent + ` IN DATABASE ` + sqlIdent + ` (SET .+)$`)
)

// ReadDumpDatabase reads the output of PgRestoreDatabaseCommand. It ignores every
// other statement. login is the one of the source: if it is empty, the owner of the
// database is taken for it. An app can give a database to another role.
func ReadDumpDatabase(script, login string) DumpDatabase {
	d := DumpDatabase{Login: login}
	for _, sql := range splitStatements(script) {
		if m := createDatabaseRE.FindStringSubmatch(sql); m != nil {
			d.Options = m[2]
		} else if m := databaseOwnerRE.FindStringSubmatch(sql); m != nil {
			if d.Login == "" {
				d.Login = sqlName(m[2])
			}
		} else if m := alterDatabaseRE.FindStringSubmatch(sql); m != nil {
			d.settings = append(d.settings, databaseSetting{"ALTER DATABASE ", " " + m[2]})
		} else if m := commentDatabaseRE.FindStringSubmatch(sql); m != nil {
			d.settings = append(d.settings, databaseSetting{"COMMENT ON DATABASE ", " " + m[2]})
		} else if m := userSettingRE.FindStringSubmatch(sql); m != nil {
			// The login of the app has another name in a new resource.
			if sqlName(m[1]) == d.Login {
				d.settings = append(d.settings, databaseSetting{"ALTER ROLE CURRENT_USER IN DATABASE ", " " + m[3]})
			} else if name := sqlName(m[1]); !slices.Contains(d.Users, name) {
				d.Users = append(d.Users, name)
			}
		}
	}
	return d
}

// Settings are the statements that give database the settings of the dump. Those of
// after would stop the restore of this database and of others, so they run last.
func (d DumpDatabase) Settings(database string) (before, after []string) {
	for _, s := range d.settings {
		sql := s.before + `"` + database + `"` + s.after
		if strings.HasPrefix(s.after, " SET default_transaction_read_only ") {
			after = append(after, sql)
		} else {
			before = append(before, sql)
		}
	}
	return before, after
}

// DatabaseOptionsSQL returns the options of the database of the connection, as
// pg_dump writes them.
const DatabaseOptionsSQL = `SELECT 'ENCODING = ' || quote_literal(pg_encoding_to_char(encoding))
|| ' LOCALE_PROVIDER = ' || CASE datlocprovider WHEN 'i' THEN 'icu' ELSE 'libc' END
|| CASE WHEN datcollate = datctype THEN ' LOCALE = ' || quote_literal(datcollate)
   ELSE ' LC_COLLATE = ' || quote_literal(datcollate) || ' LC_CTYPE = ' || quote_literal(datctype) END
|| COALESCE(' ICU_LOCALE = ' || quote_literal(daticulocale), '')
|| COALESCE(' ICU_RULES = ' || quote_literal(daticurules), '')
FROM pg_database WHERE datname = current_database()`

// CreateDatabaseLikeSQL are the statements that make database with options (see
// DumpDatabase), the first one to try first. A copy of template1 has what every
// database of an instance has. Postgres refuses it for another encoding or
// collation (TemplateDiffers), and only template0 is left.
func CreateDatabaseLikeSQL(database, options string) ([]string, error) {
	stmts, err := RecreateDatabaseSQL(database)
	if err != nil || options == "" {
		return stmts[:min(1, len(stmts))], err
	}
	return []string{stmts[0] + " " + options, stmts[0] + " TEMPLATE = template0 " + options}, nil
}

// TemplateDiffers is whether CREATE DATABASE failed because the options are not
// those of the template.
func TemplateDiffers(err error) bool {
	return err != nil && strings.Contains(err.Error(), "of the template database")
}
