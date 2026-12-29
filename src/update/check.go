package update

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	logger "github.com/donnie4w/go-logger/logger"
)

const (
	repoOwner   = "MarchSnow-1"
	repoName    = "PortRelay"
	releasesURL = "https://api.github.com/repos/" + repoOwner + "/" + repoName + "/releases/latest"
	repoURL     = "https://github.com/" + repoOwner + "/" + repoName
)

type githubRelease struct {
	TagName string `json:"tag_name"`
}

// CheckForUpdate fetches the latest release tag from GitHub and compares it
// to the current version. If a newer version is available, it logs a message.
func CheckForUpdate(currentVersion string) {
	if currentVersion == "" || currentVersion == "dev" {
		return
	}

	client := &http.Client{Timeout: 5 * time.Second}
	req, err := http.NewRequest("GET", releasesURL, nil)
	if err != nil {
		return
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", repoOwner+"/"+repoName)

	resp, err := client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return
	}

	var release githubRelease
	if err := json.NewDecoder(resp.Body).Decode(&release); err != nil {
		return
	}

	latest := strings.TrimPrefix(release.TagName, "v")
	current := strings.TrimPrefix(currentVersion, "v")

	if isNewerVersion(latest, current) {
		logger.Info("New version available: ", latest, " (current: ", currentVersion, ")")
		logger.Info("Download: ", repoURL, "/releases")
	}
}

// isNewerVersion compares dotted numeric release versions. Invalid or
// prerelease components are treated as equal so an update check never emits a
// misleading downgrade notification.
func isNewerVersion(latest, current string) bool {
	latestParts, latestOK := versionParts(latest)
	currentParts, currentOK := versionParts(current)
	if !latestOK || !currentOK {
		return false
	}
	for len(latestParts) < len(currentParts) {
		latestParts = append(latestParts, 0)
	}
	for len(currentParts) < len(latestParts) {
		currentParts = append(currentParts, 0)
	}
	for i := range latestParts {
		if latestParts[i] != currentParts[i] {
			return latestParts[i] > currentParts[i]
		}
	}
	return false
}

func versionParts(version string) ([]int, bool) {
	if version == "" {
		return nil, false
	}
	parts := strings.Split(version, ".")
	values := make([]int, len(parts))
	for i, part := range parts {
		if part == "" {
			return nil, false
		}
		value, err := strconv.Atoi(part)
		if err != nil || value < 0 {
			return nil, false
		}
		values[i] = value
	}
	return values, true
}
