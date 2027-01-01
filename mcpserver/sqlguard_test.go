package mcpserver

import (
	"errors"
	"testing"
)

func TestCheckReadOnlySQL_Allows(t *testing.T) {
	allowed := []string{
		"SELECT 1",
		"select * from lake.sales.orders limit 10",
		"SELECT 1;",
		"SELECT 1;;  \n",
		"  -- leading comment\nSELECT 1",
		"/* block */ SELECT 1",
		"/* nested /* inner */ still comment */ SELECT 1",
		"WITH t AS (SELECT 1 AS x) SELECT x FROM t",
		"FROM lake.sales.orders SELECT count(*)",
		"DESCRIBE lake.sales.orders",
		"SHOW TABLES",
		"SHOW ALL TABLES",
		"SUMMARIZE lake.sales.orders",
		"EXPLAIN SELECT 1",
		"EXPLAIN ANALYZE SELECT * FROM lake.s.t",
		"VALUES (1, 'a'), (2, 'b')",
		"TABLE lake.sales.orders",
		// Strings and quoted identifiers may hold anything, keywords and
		// semicolons included.
		"SELECT 'DROP TABLE x; DELETE FROM y' AS s",
		"SELECT 'it''s; fine'",
		`SELECT E'a\'; DROP TABLE t; --'`,
		"SELECT $$ ; DELETE FROM t $$",
		"SELECT $tag$ ; INSERT $tag$",
		`SELECT "delete", "load", "set" FROM lake.s.t`,
		`SELECT "my;col" FROM lake.s.t`,
		"SELECT 1 -- ; DROP TABLE t",
		"SELECT a FROM lake.s.t WHERE name = 'report.csv'",
		"SELECT 'a', 'b', 'c'",
		"SELECT * FROM lake.s.t WHERE x IN ('a', 'b')",
		"SELECT replace(name, 'a', 'b'), date_trunc('month', ts) FROM lake.s.t",
		"SELECT * FROM lake.s.a JOIN lake.s.b USING (id)",
		"SELECT * FROM (SELECT 'x.csv' AS f) sub",
		"SELECT CASE WHEN x THEN 1 ELSE 0 END FROM lake.s.t",
		"SELECT $1",
		"SELECT * FROM lake.s.\"Order Lines\"",
		// Names like a file type are fine where DuckDB does not make a path
		// of them: one part, a namespace, a column.
		"SELECT * FROM csv",
		"SELECT * FROM lake.db.orders",
		"SELECT t.csv FROM lake.s.t",
		"SELECT * FROM lake.s.t AS json",
		"SELECT * FROM information_schema.tables",
		"SELECT * FROM sales.orders",
		// FROM as an argument's keyword or in IS DISTINCT FROM names a
		// column, not a table.
		"SELECT TRIM(BOTH FROM d.json) FROM lake.s.d",
		"SELECT EXTRACT(year FROM e.db) FROM lake.s.e",
		"SELECT substring(x FROM 2) FROM lake.s.t",
		"SELECT * FROM lake.s.a WHERE a.x IS DISTINCT FROM a.csv",
		"SELECT * FROM lake.s.a WHERE a.x IS NOT DISTINCT FROM a.csv",
		"SELECT * FROM (SELECT 1 AS a) sub",
		"SELECT * FROM (lake.s.a CROSS JOIN lake.s.b)",
		"SELECT * FROM lake.s.t AS x (a, b)",
		"SELECT * FROM lake.s.a JOIN lake.s.b USING (id)",
	}
	for _, sql := range allowed {
		if err := CheckReadOnlySQL(sql); err != nil {
			t.Errorf("CheckReadOnlySQL(%q) = %v, want allowed", sql, err)
		}
	}
}

func TestCheckReadOnlySQL_Rejects(t *testing.T) {
	rejected := []struct {
		name string
		sql  string
	}{
		{"empty", ""},
		{"only semicolons", " ;; "},
		{"only a comment", "-- nothing"},
		{"two statements", "SELECT 1; SELECT 2"},
		{"stacked write", "SELECT 1; DROP TABLE lake.s.t"},
		{"write after comment-hidden semicolon", "SELECT 1 /* ; */; DELETE FROM t"},
		{"insert", "INSERT INTO t VALUES (1)"},
		{"update", "UPDATE t SET x = 1"},
		{"delete", "DELETE FROM t"},
		{"merge", "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE"},
		{"create", "CREATE TABLE t AS SELECT 1"},
		{"drop", "DROP TABLE t"},
		{"alter", "ALTER TABLE t ADD COLUMN y INT"},
		{"attach", "ATTACH 'x.db' AS x"},
		{"detach", "DETACH lake"},
		{"copy", "COPY t TO 'out.csv'"},
		{"install", "INSTALL httpfs"},
		{"load", "LOAD httpfs"},
		{"set", "SET threads = 1"},
		{"reset", "RESET threads"},
		{"pragma", "PRAGMA database_list"},
		{"call", "CALL pragma_version()"},
		{"export", "EXPORT DATABASE 'dir'"},
		{"import", "IMPORT DATABASE 'dir'"},
		{"use", "USE lake.other"},
		{"vacuum", "VACUUM"},
		{"checkpoint", "CHECKPOINT"},
		{"pivot head", "PIVOT t ON x"},
		{"cte insert", "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x"},
		{"cte delete", "WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x"},
		{"cte update lowercase", "with x as (select 1) update t set a = 1"},
		{"explain analyze write", "EXPLAIN ANALYZE INSERT INTO t VALUES (1)"},
		{"explain analyze delete", "EXPLAIN ANALYZE DELETE FROM t"},
		{"explain create", "EXPLAIN CREATE TABLE t (a INT)"},
		{"write in subquery", "SELECT * FROM (DELETE FROM t RETURNING *)"},
		{"unquoted keyword column", "SELECT load FROM t"},
		{"unterminated string", "SELECT 'abc"},
		{"unterminated identifier", `SELECT "abc`},
		{"unterminated comment", "SELECT 1 /* "},
		{"unterminated nested comment", "SELECT 1 /* /* */ DROP TABLE t"},
		{"unterminated dollar", "SELECT $$ abc"},
		{"read_csv", "SELECT * FROM read_csv('/etc/passwd')"},
		{"read_csv_auto", "SELECT * FROM read_csv_auto('x.csv')"},
		{"read_parquet", "SELECT * FROM read_parquet('s3://bucket/x.parquet')"},
		{"read_text", "SELECT content FROM read_text('/proc/self/environ')"},
		{"read_blob", "SELECT * FROM read_blob('x')"},
		{"read_json", "SELECT * FROM read_json('https://example.com/x.json')"},
		{"uppercase read_text", "SELECT * FROM READ_TEXT('/etc/hosts')"},
		{"quoted read_text", `SELECT * FROM "read_text"('/etc/hosts')`},
		{"schema-qualified read_text", "SELECT * FROM main.read_text('/etc/hosts')"},
		{"parquet_scan", "SELECT * FROM parquet_scan('x.parquet')"},
		{"iceberg_scan", "SELECT * FROM iceberg_scan('s3://b/t')"},
		{"postgres_scan", "SELECT * FROM postgres_scan('dsn', 'public', 't')"},
		{"glob", "SELECT * FROM glob('/**')"},
		{"query", "SELECT * FROM query('SELECT 1')"},
		{"getenv", "SELECT getenv('HOME')"},
		{"current_setting", "SELECT current_setting('s3_secret_access_key')"},
		{"duckdb_secrets", "SELECT * FROM duckdb_secrets()"},
		{"duckdb_settings", "SELECT * FROM duckdb_settings()"},
		{"file in from", "SELECT * FROM '/etc/passwd'"},
		{"s3 in from", "SELECT * FROM 's3://bucket/data.parquet'"},
		{"url in from-first", "FROM 'https://example.com/x.csv'"},
		{"file in join", "SELECT * FROM lake.s.t JOIN 'x.csv' USING (id)"},
		{"file as second table", "SELECT * FROM lake.s.t, 'x.csv'"},
		{"file in subquery from", "SELECT * FROM (SELECT * FROM 'x.csv')"},
		{"summarize file", "SUMMARIZE 'x.parquet'"},
		{"describe file", "DESCRIBE 'x.parquet'"},
		{"table file", "TABLE 'x.parquet'"},
		{"quoted path in from", `SELECT * FROM "data.csv"`},
		{"dollar-quoted path", "SELECT * FROM $$/etc/passwd$$"},
		{"escape-string path", `SELECT * FROM E'/etc/passwd'`},
		// DuckDB joins a qualified name that binds to no table into a path:
		// `data.csv` is schema "data", table "csv", and reads ./data.csv.
		{"dotted file name", "SELECT * FROM data.csv"},
		{"dotted file name, from-first", "FROM data.parquet"},
		{"dotted file name, quoted parts", `SELECT * FROM "data"."csv"`},
		{"dotted file name, spaced", "SELECT * FROM data . csv"},
		{"dotted file name, three parts", "SELECT * FROM a.b.json"},
		{"dotted file name, compressed", "SELECT * FROM f.csv.gz"},
		{"dotted file name, upper case", "SELECT * FROM DATA.CSV"},
		{"dotted database file", "SELECT * FROM x.duckdb"},
		{"dotted file name in join", "SELECT * FROM lake.s.t JOIN data.csv USING (id)"},
		{"dotted file name as second table", "SELECT * FROM lake.s.t, data.csv"},
		{"dotted file name in subquery", "SELECT * FROM (SELECT * FROM data.csv)"},
		{"describe dotted file name", "DESCRIBE data.csv"},
		{"summarize dotted file name", "SUMMARIZE data.csv"},
		{"quoted part with a dot", `SELECT * FROM dir."f.csv"`},
		{"quoted part with a slash", `SELECT * FROM lake."a/b"`},
		{"path in a middle part of a long name", `FROM a."csv?".b.c`},
		// A "(" in a FROM clause opens a table expression.
		{"file literal in a parenthesised join", "SELECT * FROM ('/etc/x.json' CROSS JOIN lake.s.t)"},
		{"quoted path in a parenthesised join", `SELECT * FROM ("/etc/x.json" CROSS JOIN lake.s.t)`},
		{"dotted file name in a parenthesised join", "SELECT * FROM (data.csv CROSS JOIN lake.s.t)"},
		{"dotted file name in a nested parenthesised join", "SELECT * FROM ((data.csv CROSS JOIN lake.s.t))"},
		// A subquery inside a call is still a subquery.
		{"file in a subquery in a call", "SELECT coalesce((SELECT a FROM data.csv), 1)"},
		{"file in an array subquery", "SELECT ARRAY(SELECT a FROM data.csv)"},
		{"file in a from-first subquery in a call", "SELECT f(FROM data.csv)"},
		{"file in a from-first subquery in extract", "SELECT EXTRACT(FROM data.csv)"},
		{"file in a select inside a call", "SELECT f(SELECT a FROM data.csv)"},
		// A "(" after a word the guard does not know is not a call.
		{"materialized cte, second table", "WITH x AS MATERIALIZED (FROM (SELECT 1 z), '/etc/x.json') SELECT * FROM x"},
		{"materialized cte, parenthesised join", "WITH x AS MATERIALIZED (FROM ('s3://b/x.parquet' CROSS JOIN lake.s.t)) SELECT * FROM x"},
		{"materialized cte, nested with", "WITH x AS MATERIALIZED (WITH y AS (SELECT 1) FROM '/etc/x.json') SELECT * FROM x"},
		{"not materialized cte, dotted file", "WITH x AS NOT MATERIALIZED (FROM (SELECT 1 z), data.csv) SELECT * FROM x"},
		{"subquery after between", "SELECT 1 WHERE 1 BETWEEN (WITH y AS (SELECT 1) FROM '/etc/x.json') AND 5"},
		{"subquery after like", "SELECT 1 WHERE 'x' LIKE (WITH y AS (SELECT 1) FROM data.csv)"},
		{"subquery in count distinct", "SELECT count(DISTINCT (WITH y AS (SELECT 1) FROM 's3://b/x.parquet'))"},
		{"subquery inside extract", "SELECT EXTRACT(year FROM (FROM data.csv))"},
		{"subquery inside trim", "SELECT TRIM(BOTH FROM (SELECT a FROM lake.s.t, data.csv))"},
	}
	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckReadOnlySQL(tc.sql)
			if err == nil {
				t.Fatalf("CheckReadOnlySQL(%q) = nil, want rejection", tc.sql)
			}
			if !errors.Is(err, ErrQueryRejected) {
				t.Errorf("error %v does not wrap ErrQueryRejected", err)
			}
		})
	}
}

// TestCheckReadOnlySQL_LexerAgreesWithDuckDB covers the two places the guard
// once read SQL differently from DuckDB: a "--" comment ends at \r as well as
// \n, and DuckDB treats Unicode white space as a separator (a statement
// "INSERT<NBSP>INTO" is an INSERT), so the guard must never take such a
// character for part of a word.
func TestCheckReadOnlySQL_LexerAgreesWithDuckDB(t *testing.T) {
	rejected := []string{
		// The audit's two reproductions.
		"SELECT 1 AS a --\r , (SELECT content FROM read_text('/path')) AS x",
		"WITH x AS (SELECT 1 AS i) INSERT\u00a0INTO t SELECT * FROM x",
		// Other line ends after a comment.
		"SELECT 1 --\r DELETE FROM t",
		"SELECT 1 --x\r\n, read_text('/etc/passwd')",
		"SELECT 1 -- a\rUNION SELECT content FROM read_text('/p')",
	}
	// Every Unicode white space (and the invisible separators DuckDB or a
	// client might fold to one) between two keywords.
	for _, sep := range []string{
		"\u00a0", "\u1680", "\u2000", "\u2001", "\u2002", "\u2003", "\u2004", "\u2005",
		"\u2006", "\u2007", "\u2008", "\u2009", "\u200a", "\u2028", "\u2029", "\u202f",
		"\u205f", "\u3000", "\u0085", "\u180e", "\u200b", "\ufeff",
	} {
		rejected = append(rejected,
			"WITH x AS (SELECT 1 AS i) INSERT"+sep+"INTO t SELECT * FROM x",
			"SELECT"+sep+"1",
			"SELECT a FROM t"+sep+"; DROP TABLE t",
			"SELECT read_text"+sep+"('/p')",
		)
	}
	for _, sql := range rejected {
		if err := CheckReadOnlySQL(sql); !errors.Is(err, ErrQueryRejected) {
			t.Errorf("CheckReadOnlySQL(%q) = %v, want ErrQueryRejected", sql, err)
		}
	}

	allowed := []string{
		"SELECT 1 --\r\n",
		"SELECT 1 -- comment\r\nFROM lake.s.t",
		"SELECT 1\r\nFROM lake.s.t",
		// Unicode letters stay identifiers, and anything goes inside strings,
		// quoted identifiers and comments.
		"SELECT město, čas FROM lake.s.t",
		"SELECT 'a\u00a0b', \"x\u00a0y\" FROM lake.s.t",
		"SELECT 1 -- poznámka\u00a0s mezerou\nFROM lake.s.t",
		"/* \u3000 */ SELECT 1",
	}
	for _, sql := range allowed {
		if err := CheckReadOnlySQL(sql); err != nil {
			t.Errorf("CheckReadOnlySQL(%q) = %v, want nil", sql, err)
		}
	}
}

func TestCheckReadOnlySQL_RefusesNonASCIIDollarTag(t *testing.T) {
	sql := "SELECT $t\u00a0$ x $t\u00a0$"
	if err := CheckReadOnlySQL(sql); !errors.Is(err, ErrQueryRejected) {
		t.Errorf("CheckReadOnlySQL(%q) = %v, want ErrQueryRejected", sql, err)
	}
}

// DuckDB ends a number before an e that starts no exponent, so "1EXPORT" is
// 1 followed by the word EXPORT; the guard must see that word too.
func TestCheckReadOnlySQL_NumberEndsBeforeAWord(t *testing.T) {
	for _, sql := range []string{"SELECT 1EXPORT", "SELECT 1e EXPORT", "SELECT 2EXECUTE"} {
		if err := CheckReadOnlySQL(sql); !errors.Is(err, ErrQueryRejected) {
			t.Errorf("CheckReadOnlySQL(%q) = %v, want ErrQueryRejected", sql, err)
		}
	}
	for _, sql := range []string{"SELECT 1e5", "SELECT 1.5E-3", "SELECT 2e+10 AS x", "SELECT 1_000"} {
		if err := CheckReadOnlySQL(sql); err != nil {
			t.Errorf("CheckReadOnlySQL(%q) = %v, want nil", sql, err)
		}
	}
}
