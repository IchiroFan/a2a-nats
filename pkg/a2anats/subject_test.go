package a2anats

import (
	"testing"
)

func TestSubjectBuilder_GeneralSubject(t *testing.T) {
	sb := NewSubjectBuilder("mail", "customer-support")
	want := "a2a.mail.customer-support"
	if got := sb.GeneralSubject(); got != want {
		t.Errorf("GeneralSubject() = %q, want %q", got, want)
	}
}

func TestSubjectBuilder_InstanceSubject(t *testing.T) {
	sb := NewSubjectBuilder("mail", "customer-support").WithInstanceID("i-abc123")
	want := "a2a.mail.customer-support.instances.i-abc123"
	if got := sb.InstanceSubject(); got != want {
		t.Errorf("InstanceSubject() = %q, want %q", got, want)
	}
}

func TestSubjectBuilder_HeartbeatSubject(t *testing.T) {
	sb := NewSubjectBuilder("mail", "customer-support").WithInstanceID("i-abc123")
	want := "a2a.mail.customer-support.hb.i-abc123"
	if got := sb.HeartbeatSubject(); got != want {
		t.Errorf("HeartbeatSubject() = %q, want %q", got, want)
	}
}

func TestSubjectBuilder_TaskEventSubject(t *testing.T) {
	sb := NewSubjectBuilder("mail", "customer-support")
	want := "a2a.mail.customer-support.tasks.task-001"
	if got := sb.TaskEventSubject("task-001"); got != want {
		t.Errorf("TaskEventSubject() = %q, want %q", got, want)
	}
}

func TestSubjectBuilder_NotificationSubject(t *testing.T) {
	sb := NewSubjectBuilder("mail", "my-agent")
	want := "a2a.notify.my-agent"
	if got := sb.NotificationSubject(); got != want {
		t.Errorf("NotificationSubject() = %q, want %q", got, want)
	}
}

func TestParseAgentSubject(t *testing.T) {
	tests := []struct {
		subject       string
		wantCap       string
		wantAgentID   string
		wantErr       bool
	}{
		{"a2a.mail.customer-support", "mail", "customer-support", false},
		{"a2a.calendar.cal-prod-02", "calendar", "cal-prod-02", false},
		{"a2a.mail.customer-support.instances.i-abc123", "mail", "customer-support", false},
		{"a2a.mail.customer-support.hb.i-abc123", "mail", "customer-support", false},
		{"a2a.mail.customer-support.tasks.task-001", "mail", "customer-support", false},
		{"invalid-subject", "", "", true},
		{"nats://a2a.mail.test", "", "", true},
	}

	for _, tt := range tests {
		gotCap, gotAgentID, err := ParseAgentSubject(tt.subject)
		if (err != nil) != tt.wantErr {
			t.Errorf("ParseAgentSubject(%q) error = %v, wantErr = %v", tt.subject, err, tt.wantErr)
			continue
		}
		if gotCap != tt.wantCap {
			t.Errorf("ParseAgentSubject(%q) capability = %q, want %q", tt.subject, gotCap, tt.wantCap)
		}
		if gotAgentID != tt.wantAgentID {
			t.Errorf("ParseAgentSubject(%q) agentID = %q, want %q", tt.subject, gotAgentID, tt.wantAgentID)
		}
	}
}

func TestMatchCapability(t *testing.T) {
	if !MatchCapability("a2a.mail.customer-support", "mail") {
		t.Error("MatchCapability should be true for matching capability")
	}
	if MatchCapability("a2a.mail.customer-support", "calendar") {
		t.Error("MatchCapability should be false for non-matching capability")
	}
	if MatchCapability("invalid", "mail") {
		t.Error("MatchCapability should be false for invalid subject")
	}
}

func TestSubjectForCapability(t *testing.T) {
	want := "a2a.mail.*"
	if got := SubjectForCapability("mail"); got != want {
		t.Errorf("SubjectForCapability() = %q, want %q", got, want)
	}
}

func TestHeartbeatWildcard(t *testing.T) {
	want := "a2a.mail.*.hb.>"
	if got := HeartbeatWildcard("mail"); got != want {
		t.Errorf("HeartbeatWildcard() = %q, want %q", got, want)
	}
}

func TestAllHeartbeatsWildcard(t *testing.T) {
	want := "a2a.*.*.hb.>"
	if got := AllHeartbeatsWildcard(); got != want {
		t.Errorf("AllHeartbeatsWildcard() = %q, want %q", got, want)
	}
}
