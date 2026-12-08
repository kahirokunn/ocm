package helper

import "strings"

const (
	// HostingOwnerLabel carries the expected owner in this prototype in lieu of a Work API field.
	HostingOwnerLabel       = "proto.work.open-cluster-management.io/hosting-owner"
	HostingResourceConflict = "HostingResourceConflict"
	HostingAddonAnnotation  = "addon.open-cluster-management.io/hosting-addon"
)

// ExpectedHostingOwner decodes the prototype label. Kubernetes names cannot contain underscores.
func ExpectedHostingOwner(labels map[string]string) string {
	return strings.Replace(labels[HostingOwnerLabel], "_", "/", 1)
}
