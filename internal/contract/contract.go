/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package contract builds the CloudEvents described in docs/contract.md. Every
// source goes through here, so all events share the same envelope rules.
package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
)

const (
	TypeMembershipGranted = "io.platform-mesh.iam.membership.granted.v1alpha1"
	TypeMembershipRevoked = "io.platform-mesh.iam.membership.revoked.v1alpha1"
	TypeAccountMembers    = "io.platform-mesh.iam.account.members.v1alpha1"
	TypeUserLoggedIn      = "io.platform-mesh.iam.user.loggedin.v1alpha1"
	TypeUserCreated       = "io.platform-mesh.iam.user.created.v1alpha1"
	TypeUserDeleted       = "io.platform-mesh.iam.user.deleted.v1alpha1"

	// ReservedTypePrefix is for the platform's own events. Providers can't send
	// types that start with it, or with anything that reads like it (see
	// IsReservedType).
	ReservedTypePrefix = "io.platform-mesh."

	// OrgExtension carries the org name, so subscribers can filter without
	// reading the payload.
	OrgExtension = "pmorg"
	// AccountExtension carries the account id of provider events that are for
	// one account, the same value as accountId in the membership events. The
	// account must belong to pmorg.
	AccountExtension = "pmaccount"
)

// User identifies a person the way Platform Mesh does: by the value of the
// user claim the platform admin configured, email by default.
type User struct {
	ID string `json:"id"`
	// Email, FirstName and LastName are set where the identity provider knows
	// them. Logins, created users and member snapshots carry them, membership
	// events and deleted users don't.
	Email     string `json:"email,omitempty"`
	FirstName string `json:"firstName,omitempty"`
	LastName  string `json:"lastName,omitempty"`
}

// UserLoggedIn is a login in one of the org's realms. It has no IP address,
// session or client.
type UserLoggedIn struct {
	Org  string `json:"org"`
	User User   `json:"user"`
}

// UserCreated is a user who joined the org: they got their first role in it.
type UserCreated struct {
	Org  string `json:"org"`
	User User   `json:"user"`
	// Errors is like in AccountMembers.
	Errors []SnapshotError `json:"errors,omitempty"`
}

// UserDeleted is a user who left the org: their last role in it was removed.
// Its user has only the id.
type UserDeleted struct {
	Org  string `json:"org"`
	User User   `json:"user"`
}

type Membership struct {
	Org     string `json:"org"`
	Account string `json:"account"`
	// AccountID is unique in the platform, unlike the name of a nested account.
	AccountID string `json:"accountId"`
	// AccountPath is the account's kcp workspace path. Empty if the workspace
	// was gone before the event was built.
	AccountPath string `json:"accountPath,omitempty"`
	Role        string `json:"role"`
	User        User   `json:"user"`
}

// Member is a user and every role they have on an account.
type Member struct {
	User  User     `json:"user"`
	Roles []string `json:"roles"`
}

// AccountMembers is the full member list of an account.
type AccountMembers struct {
	Org         string   `json:"org"`
	Account     string   `json:"account"`
	AccountID   string   `json:"accountId"`
	AccountPath string   `json:"accountPath,omitempty"`
	Members     []Member `json:"members"`
	// Errors lists what went wrong while the snapshot was built. Empty when
	// nothing did.
	Errors []SnapshotError `json:"errors,omitempty"`
}

// SnapshotError is one of a fixed set of codes, so subscribers can switch on
// them. A new code is a contract change and goes into docs/contract.md and the
// OpenAPI enum.
type SnapshotError string

const (
	// ErrorNamesUnavailable means the names could not be read from Keycloak, so
	// the snapshot has none, though some members may have them.
	ErrorNamesUnavailable SnapshotError = "namesUnavailable"
)

// AccountID is the logical cluster of the workspace that holds the Account
// object and the account's name, the same pair AccountInfo shows as
// originClusterId and name.
func AccountID(cluster, name string) string {
	return cluster + "/" + name
}

// ProviderSource is the source the ingress sets on every event of a provider:
// the provider's workspace and its APIExport. Providers can't choose it.
func ProviderSource(cluster, apiExport string) string {
	return "platform-mesh.io/providers/" + cluster + "/" + apiExport
}

// MembershipChanged builds a granted or revoked event. changeKey identifies the
// change at the source; the same change always gives the same event id.
func MembershipChanged(granted bool, m Membership, changeKey string, at time.Time) (cloudevents.Event, error) {
	typ := TypeMembershipRevoked
	if granted {
		typ = TypeMembershipGranted
	}
	return newEvent(typ, m.Org, "accounts/"+m.AccountID, id(m.Org, changeKey), at, m)
}

// MembersSnapshot builds a members event. at is when the list was read. The id
// comes from changeKey, the last change that led to it, and from the list: a
// retry gives the same id, unless the list changed in between, because then it
// is another event.
func MembersSnapshot(m AccountMembers, changeKey string, at time.Time) (cloudevents.Event, error) {
	if m.Members == nil {
		// An account without members has an empty list, not null.
		m.Members = []Member{}
	}
	data, err := json.Marshal(m)
	if err != nil {
		return cloudevents.Event{}, err
	}
	return newEvent(TypeAccountMembers, m.Org, "accounts/"+m.AccountID, id(m.Org, TypeAccountMembers, changeKey, string(data)), at, m)
}

// LoggedIn builds a login event. keycloakEventID is the id of the stored
// Keycloak event, so a repeat gives the same event id. at is the login time.
func LoggedIn(org string, user User, keycloakEventID string, at time.Time) (cloudevents.Event, error) {
	return newEvent(TypeUserLoggedIn, org, "users/"+user.ID, id(org, "keycloak", keycloakEventID), at, UserLoggedIn{Org: org, User: user})
}

// Created builds a user created event. changeKey identifies the change that
// gave the user their first role in the org; the same change always gives the
// same event id.
func Created(u UserCreated, changeKey string, at time.Time) (cloudevents.Event, error) {
	return newEvent(TypeUserCreated, u.Org, "users/"+u.User.ID, id(u.Org, TypeUserCreated, changeKey), at, u)
}

// Deleted builds a user deleted event, like Created, for the change that took
// the user's last role. Only the user id is kept.
func Deleted(org, userID, changeKey string, at time.Time) (cloudevents.Event, error) {
	return newEvent(TypeUserDeleted, org, "users/"+userID, id(org, TypeUserDeleted, changeKey), at, UserDeleted{Org: org, User: User{ID: userID}})
}

func newEvent(typ, org, subject, eventID string, at time.Time, data any) (cloudevents.Event, error) {
	e := cloudevents.NewEvent()
	e.SetID(eventID)
	e.SetType(typ)
	e.SetSource("platform-mesh.io/orgs/" + org + "/iam")
	e.SetSubject(subject)
	e.SetTime(at)
	e.SetExtension(OrgExtension, org)
	err := e.SetData(cloudevents.ApplicationJSON, data)
	return e, err
}

func id(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "/")))
	return hex.EncodeToString(sum[:16])
}

// reservedLetters is ReservedTypePrefix with only its letters and digits.
const reservedLetters = "ioplatformmesh"

// IsReservedType reports whether a type is, or looks like, one of the
// platform's own. Besides ReservedTypePrefix it catches look-alikes such as
// io.platform-mesh-iam.… or io.PlatformMesh.…: case and every character that
// is not a letter or digit are ignored.
func IsReservedType(t string) bool {
	var b strings.Builder
	for _, r := range strings.ToLower(t) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			if b.Len() == len(reservedLetters) {
				break
			}
		}
	}
	return b.String() == reservedLetters
}
