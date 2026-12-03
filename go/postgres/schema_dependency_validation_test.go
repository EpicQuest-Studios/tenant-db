package postgres

import (
	"strings"
	"testing"
)

func TestDependencyDefinitionSQLAllowlist(t *testing.T) {
	cases := []struct {
		name       string
		definition string
		object     dependencyShellObject
	}{
		{"enum", "CREATE TYPE s.mood AS ENUM ('ready','sealed');\nALTER TYPE s.mood OWNER TO tenantdb_owner", dependencyShellObject{class: dependencyShellType, kind: "e", schema: "s", name: "mood", owner: "tenantdb_owner"}},
		{"sequence", "CREATE SEQUENCE s.seq START WITH 5 INCREMENT BY 2 MINVALUE 5 MAXVALUE 99 CACHE 3;\nALTER SEQUENCE s.seq OWNER TO tenantdb_owner", dependencyShellObject{class: dependencyShellSequence, schema: "s", name: "seq", owner: "tenantdb_owner"}},
		{"reference-table", "CREATE TABLE public.shared_ref(id integer NOT NULL);\nALTER TABLE public.shared_ref ADD CONSTRAINT shared_ref_pkey PRIMARY KEY(id);\nALTER TABLE public.shared_ref OWNER TO tenantdb_owner", dependencyShellObject{class: dependencyShellTable, schema: "public", name: "shared_ref", owner: "tenantdb_owner"}},
		{"plpgsql-function", "CREATE OR REPLACE FUNCTION public.shared_fn() RETURNS integer LANGUAGE plpgsql AS $function$ BEGIN RETURN 1; END; $function$;\nALTER FUNCTION public.shared_fn() OWNER TO tenantdb_owner", dependencyShellObject{class: dependencyShellFunction, schema: "public", name: "shared_fn", owner: "tenantdb_owner"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateDependencyDefinitionSQL(tc.definition, tc.object); err != nil {
				t.Fatalf("allowed shell rejected: %v", err)
			}
		})
	}
}

func TestDependencyDefinitionSQLRejectsArbitrarySQL(t *testing.T) {
	object := dependencyShellObject{class: dependencyShellTable, schema: "public", name: "shared_ref", owner: "tenantdb_owner"}
	cases := []string{
		"SELECT 1",
		"DROP TABLE public.shared_ref",
		"CREATE TABLE public.shared_ref(id integer); SELECT 1",
		"CREATE TABLE public.shared_ref(id integer); GRANT SELECT ON public.shared_ref TO PUBLIC",
		"CREATE TABLE public.shared_ref(id integer REFERENCES public.other(id))",
		"CREATE TABLE public.other(id integer)",
		"CREATE TABLE public.shared_ref(id integer); ALTER TABLE public.shared_ref ADD CONSTRAINT bad FOREIGN KEY(id) REFERENCES public.other(id)",
	}
	for _, definition := range cases {
		if err := validateDependencyDefinitionSQL(definition, object); err == nil {
			t.Fatalf("unsafe definition accepted: %s", definition)
		}
	}
}

func TestFunctionSchemaReferenceScanner(t *testing.T) {
	body := "BEGIN PERFORM fd_src.lookup(id); PERFORM 'fd_src.literal'; -- fd_src.comment\nRETURN 1; END"
	normalized, found := transformSQLSchemaReferences(body, "fd_src", "fd_dst")
	if !found {
		t.Fatal("qualified function body reference was not detected")
	}
	if !strings.Contains(normalized, "fd_dst.lookup") || !strings.Contains(normalized, "'fd_src.literal'") || !strings.Contains(normalized, "fd_src.comment") {
		t.Fatalf("unexpected scanner normalization: %s", normalized)
	}
	entry, found := normalizeFunctionConfigEntry("search_path=fd_src, public", "fd_src", "fd_dst")
	if !found || !strings.Contains(entry, "fd_dst") {
		t.Fatalf("search_path config was not normalized: %q found=%v", entry, found)
	}
}
