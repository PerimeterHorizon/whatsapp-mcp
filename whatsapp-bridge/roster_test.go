package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

var (
	exampleGroup = types.JID{User: "120363000000000001", Server: types.GroupServer}
	aliceLID     = types.JID{User: "100000000000001", Server: types.HiddenUserServer}
	alicePN      = types.JID{User: "15555550101", Server: types.DefaultUserServer}
	carolLID     = types.JID{User: "100000000000002", Server: types.HiddenUserServer}
	bobLID       = types.JID{User: "100000000000003", Server: types.HiddenUserServer}
	bobPN        = types.JID{User: "15555550102", Server: types.DefaultUserServer}
)

func withFetch(t *testing.T, fn func(context.Context, *whatsmeow.Client, types.JID) (*types.GroupInfo, error)) {
	t.Helper()
	previous := fetchGroupInfo
	fetchGroupInfo = fn
	rosterMu.Lock()
	rosterCache = map[string]GroupRoster{}
	rosterMu.Unlock()
	t.Cleanup(func() { fetchGroupInfo = previous })
}

func exampleInfo() *types.GroupInfo {
	info := &types.GroupInfo{JID: exampleGroup}
	info.GroupName.Name = "Example Group"
	info.Participants = []types.GroupParticipant{
		{JID: aliceLID, LID: aliceLID, IsAdmin: true},  // phone only via the LID map
		{JID: carolLID, LID: carolLID},                 // unresolvable: no phone invented
		{JID: bobLID, LID: bobLID, PhoneNumber: bobPN}, // phone carried by WhatsApp
	}
	return info
}

func TestRosterFromGroupInfo_ResolvesPhonesWithoutInventingThem(t *testing.T) {
	client := newTestClient(&mockLIDStore{pnByLID: map[types.JID]types.JID{aliceLID: alicePN}})
	roster := rosterFromGroupInfo(context.Background(), client, exampleInfo(), time.Date(2026, 10, 13, 3, 0, 0, 0, time.UTC))

	if roster.Name != "Example Group" || roster.JID != exampleGroup.String() {
		t.Fatalf("roster identity wrong: %+v", roster)
	}
	byJID := map[string]WebhookParticipant{}
	for _, p := range roster.Participants {
		byJID[p.JID] = p
	}
	if got := byJID[aliceLID.String()]; got.Phone != "15555550101" || got.LID != aliceLID.String() || !got.IsAdmin {
		t.Errorf("LID-map resolution failed: %+v", got)
	}
	if got := byJID[carolLID.String()]; got.Phone != "" || got.LID != carolLID.String() {
		t.Errorf("unresolvable LID must carry no phone: %+v", got)
	}
	if got := byJID[bobLID.String()]; got.Phone != "15555550102" {
		t.Errorf("carried phone lost: %+v", got)
	}
}

func TestGroupRoster_CachesUntilInvalidated(t *testing.T) {
	calls := 0
	withFetch(t, func(context.Context, *whatsmeow.Client, types.JID) (*types.GroupInfo, error) {
		calls++
		return exampleInfo(), nil
	})
	client := newTestClient(&mockLIDStore{})
	if _, err := groupRoster(context.Background(), client, exampleGroup); err != nil {
		t.Fatal(err)
	}
	if _, err := groupRoster(context.Background(), client, exampleGroup); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("expected one network read while cached, got %d", calls)
	}
	invalidateRoster(exampleGroup)
	if _, err := groupRoster(context.Background(), client, exampleGroup); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("expected a re-read after invalidation, got %d", calls)
	}
}

func TestGroupRoster_RefusesNonGroup(t *testing.T) {
	withFetch(t, func(context.Context, *whatsmeow.Client, types.JID) (*types.GroupInfo, error) {
		t.Fatal("must not fetch for a person jid")
		return nil, nil
	})
	if _, err := groupRoster(context.Background(), newTestClient(&mockLIDStore{}), alicePN); err == nil {
		t.Fatal("expected an error for a non-group jid")
	}
}

func TestDescribeObservation_GroupMessageCarriesRosterAndSender(t *testing.T) {
	withFetch(t, func(context.Context, *whatsmeow.Client, types.JID) (*types.GroupInfo, error) {
		return exampleInfo(), nil
	})
	client := newTestClient(&mockLIDStore{pnByLID: map[types.JID]types.JID{aliceLID: alicePN}})
	msg := buildTextMessage(exampleGroup, aliceLID, alicePN, types.EmptyJID, false, "example message")
	msg.Info.PushName = "Alice"

	payload := describeObservation(client, msg, exampleGroup, "", aliceLID.User, "example message", exampleGroup.String(), "", "", "", "", "", testLogger())

	if !payload.IsGroup || payload.ChatName != "Example Group" {
		t.Errorf("group identity missing: %+v", payload)
	}
	if payload.SenderJID != aliceLID.String() || payload.SenderPhone != "15555550101" || payload.SenderPushName != "Alice" {
		t.Errorf("sender identity missing: jid=%s phone=%s push=%s", payload.SenderJID, payload.SenderPhone, payload.SenderPushName)
	}
	if len(payload.Participants) != 3 || payload.RosterObservedAt == "" {
		t.Errorf("roster missing: %+v", payload)
	}
	// WhatsApp's own send time must survive the richer payload.
	if payload.Timestamp == "" {
		t.Errorf("provider timestamp lost: %+v", payload)
	}
	// Legacy fields are untouched so the bot's existing capture keeps working unchanged.
	if payload.Sender != aliceLID.User || payload.ChatJID != exampleGroup.String() {
		t.Errorf("legacy fields changed: %+v", payload)
	}
	body, _ := json.Marshal(payload)
	for _, key := range []string{`"chatName"`, `"senderJid"`, `"senderPhone"`, `"participants"`, `"rosterObservedAt"`} {
		if !contains(string(body), key) {
			t.Errorf("json lacks %s: %s", key, body)
		}
	}
}

func TestDescribeObservation_RosterFailureForwardsWithoutRoster(t *testing.T) {
	withFetch(t, func(context.Context, *whatsmeow.Client, types.JID) (*types.GroupInfo, error) {
		return nil, errors.New("not connected")
	})
	client := newTestClient(&mockLIDStore{})
	msg := buildTextMessage(exampleGroup, carolLID, types.EmptyJID, types.EmptyJID, false, "example message")

	payload := describeObservation(client, msg, exampleGroup, "Example Group", carolLID.User, "example message", exampleGroup.String(), "", "", "", "", "", testLogger())

	if payload.Participants != nil || payload.RosterObservedAt != "" {
		t.Errorf("a failed roster read must not fabricate membership: %+v", payload)
	}
	if payload.SenderPhone != "" {
		t.Errorf("an unresolvable LID must not become a phone: %+v", payload)
	}
	if payload.ChatName != "Example Group" || !payload.IsGroup {
		t.Errorf("chat identity lost: %+v", payload)
	}
}

func TestDescribeObservation_DirectMessageHasNoRoster(t *testing.T) {
	withFetch(t, func(context.Context, *whatsmeow.Client, types.JID) (*types.GroupInfo, error) {
		t.Fatal("direct messages never read a roster")
		return nil, nil
	})
	client := newTestClient(&mockLIDStore{})
	msg := buildTextMessage(alicePN, alicePN, types.EmptyJID, types.EmptyJID, false, "example message")
	payload := describeObservation(client, msg, alicePN, "Alice", alicePN.User, "example message", alicePN.String(), "", "", "", "", "", testLogger())
	if payload.IsGroup || payload.Participants != nil || payload.SenderPhone != "15555550101" {
		t.Errorf("direct message shape wrong: %+v", payload)
	}
}

func contains(haystack, needle string) bool {
	return len(needle) == 0 || (len(haystack) >= len(needle) && indexOf(haystack, needle) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
