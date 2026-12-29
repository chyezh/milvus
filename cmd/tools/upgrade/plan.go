package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
)

const (
	putAction    = "Put"
	deleteAction = "Delete"
)

type finding struct {
	Level       string `json:"level"`
	Code        string `json:"code"`
	Resource    string `json:"resource"`
	Message     string `json:"message"`
	Remediation string `json:"remediation"`
}

type mutation struct {
	Key    string `json:"key"`
	Action string `json:"action"`
	Reason string `json:"reason"`
	before entry
	value  []byte
}

type report struct {
	Command    string         `json:"command"`
	Meta       string         `json:"meta_root_path"`
	Revision   int64          `json:"revision"`
	DryRun     bool           `json:"dry_run"`
	Summary    map[string]int `json:"cluster_summary"`
	Blockers   int            `json:"blockers"`
	Findings   []finding      `json:"findings"`
	Checklist  []string       `json:"checklist,omitempty"`
	Changes    []mutation     `json:"changes"`
	Applied    int            `json:"applied"`
	BackupFile string         `json:"backup_file,omitempty"`
}

func newReport(command, meta string, dryRun bool) *report {
	return &report{
		Command: command, Meta: meta, DryRun: dryRun, Summary: make(map[string]int),
		Changes: []mutation{}, Findings: []finding{},
	}
}

func (r *report) block(code, resource, msg, fix string) {
	r.Blockers++
	r.Findings = append(r.Findings, finding{"Blocker", code, resource, msg, fix})
}

func (r *report) warn(code, resource, msg, fix string) {
	r.Findings = append(r.Findings, finding{"Warning", code, resource, msg, fix})
}

func (r *report) plan(ctx context.Context, s *clusterSnapshot, cleanup bool) {
	r.precheck(ctx, s)
	r.planLoads(s)
	r.planSegments(s)
	// All replacement records must be durable before removing any input.
	// Remove collection load rows first so a resumed run never derives a
	// different config from partially removed partitions or replicas.
	if cleanup {
		for _, prefix := range legacyPrefixes {
			keys := make([]string, 0)
			for key := range s.raw {
				if strings.HasPrefix(key, s.meta+"/"+prefix+"/") {
					keys = append(keys, key)
				}
			}
			slices.Sort(keys)
			for _, key := range keys {
				r.Changes = append(r.Changes, mutation{Key: key, Action: deleteAction, Reason: "cleanup legacy QueryCoord metadata", before: s.raw[key]})
			}
		}
	}
	slices.SortFunc(r.Findings, func(a, b finding) int {
		return cmp.Or(cmp.Compare(a.Level, b.Level), cmp.Compare(a.Code, b.Code), cmp.Compare(a.Resource, b.Resource))
	})
}

func (r *report) render(out io.Writer, format string) error {
	if format == "json" {
		return json.NewEncoder(out).Encode(r)
	}
	var text strings.Builder
	fmt.Fprintf(&text, "%s meta=%s revision=%d dry_run=%t blockers=%d changes=%d applied=%d\n", r.Command, r.Meta, r.Revision, r.DryRun, r.Blockers, len(r.Changes), r.Applied)
	if r.BackupFile != "" {
		fmt.Fprintf(&text, "Backup %s\n", r.BackupFile)
	}
	for _, name := range slices.Sorted(maps.Keys(r.Summary)) {
		fmt.Fprintf(&text, "  %s=%d\n", name, r.Summary[name])
	}
	for _, f := range r.Findings {
		fmt.Fprintf(&text, "[%s] %s %s  %s  %s\n", f.Level, f.Code, f.Resource, f.Message, f.Remediation)
	}
	for _, m := range r.Changes {
		fmt.Fprintf(&text, "%s %s  %s\n", m.Action, m.Key, m.Reason)
	}
	for _, item := range r.Checklist {
		fmt.Fprintf(&text, "[ ] %s\n", item)
	}
	_, err := io.WriteString(out, text.String())
	return err
}
