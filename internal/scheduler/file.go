package scheduler

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
)

// Definition is one schedule as declared in the cron file.
type Definition struct {
	Name        string          `json:"name"`
	Queue       string          `json:"queue"`
	Cron        string          `json:"cron"`
	Timezone    string          `json:"timezone"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	MaxAttempts int             `json:"max_attempts"`
	Enabled     *bool           `json:"enabled"` // absent means true
}

type cronFile struct {
	Schedules []Definition `json:"schedules"`
}

// LoadFile reads and fully validates a cron file at process start, applying
// defaults (timezone UTC, payload {}, enabled true).
func LoadFile(path string) ([]Definition, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("scheduler: cron file: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var doc cronFile
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("scheduler: cron file %s: parse: %w", path, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("scheduler: cron file %s: parse: trailing data after the document", path)
	}
	// Not "prune everything": an empty file is more likely a mistake.
	if len(doc.Schedules) == 0 {
		return nil, fmt.Errorf("scheduler: cron file %s: no schedules declared", path)
	}

	seen := make(map[string]bool, len(doc.Schedules))
	for i := range doc.Schedules {
		d := &doc.Schedules[i]
		if err := d.validate(); err != nil {
			return nil, fmt.Errorf("scheduler: cron file %s: schedule %d: %w", path, i, err)
		}
		if seen[d.Name] {
			return nil, fmt.Errorf("scheduler: cron file %s: schedule %q declared twice", path, d.Name)
		}
		seen[d.Name] = true
	}
	return doc.Schedules, nil
}

// validate checks one definition and applies its defaults in place.
func (d *Definition) validate() error {
	if d.Name == "" {
		return errors.New("name is required")
	}
	if d.Queue == "" {
		return fmt.Errorf("schedule %q: queue is required", d.Name)
	}
	if d.Timezone == "" {
		d.Timezone = "UTC"
	}
	if _, err := ParseSpec(d.Cron, d.Timezone); err != nil {
		return fmt.Errorf("schedule %q: %w", d.Name, err)
	}
	if d.Priority > math.MaxInt16 || d.Priority < math.MinInt16 {
		return fmt.Errorf("schedule %q: priority %d is out of range (%d..%d)",
			d.Name, d.Priority, math.MinInt16, math.MaxInt16)
	}
	// Zero defers to the store's default dead-letter threshold.
	if d.MaxAttempts < 0 || d.MaxAttempts > math.MaxInt32 {
		return fmt.Errorf("schedule %q: max_attempts %d is out of range (0..%d)",
			d.Name, d.MaxAttempts, math.MaxInt32)
	}
	// Require an object: catches a quoted object like "{\"ms\":50}", which
	// would decode as a string.
	switch p := bytes.TrimSpace(d.Payload); {
	case len(p) == 0 || bytes.Equal(p, []byte("null")):
		d.Payload = json.RawMessage(`{}`)
	case p[0] != '{':
		return fmt.Errorf("schedule %q: payload must be a JSON object", d.Name)
	}
	if d.Enabled == nil {
		on := true
		d.Enabled = &on
	}
	return nil
}

// enabled treats absent as true, for definitions built in code.
func (d Definition) enabled() bool {
	return d.Enabled == nil || *d.Enabled
}
