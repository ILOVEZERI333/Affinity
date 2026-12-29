package scraper

import (
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// A target may be a link to a series page instead of an ID for SourceURL. The
// page is recognised by what it embeds, not by its hostname, so a site that
// moves to a new domain only needs the link updated.

// userAgent identifies the poller to the sites it reads.
const userAgent = "affinity/0.1 (chapter notifier)"

func isLink(target string) bool {
	return strings.HasPrefix(target, "https://") || strings.HasPrefix(target, "http://")
}

var (
	comixData     = regexp.MustCompile(`(?s)<script[^>]*\bid=["']initial-data["'][^>]*>(.*?)</script>`)
	linkedData    = regexp.MustCompile(`(?s)<script[^>]*\btype=["']application/ld\+json["'][^>]*>(.*?)</script>`)
	chapterInName = regexp.MustCompile(`(?i)chapter\s+(\d+(?:\.\d+)?)\b`)
)

// parseSeriesPage extracts chapters from a series page.
func parseSeriesPage(target string, body []byte) ([]Chapter, error) {
	if m := comixData.FindSubmatch(body); m != nil {
		return parseComix(target, m[1])
	}
	for _, m := range linkedData.FindAllSubmatch(body, -1) {
		if chapters := parseBookSeries(target, m[1]); len(chapters) > 0 {
			return chapters, nil
		}
	}
	return nil, errors.New("no chapter data found on series page")
}

// parseComix reads Comix's embedded page state. The page only names the newest
// chapter, so several releases between two polls are announced as one.
func parseComix(target string, data []byte) ([]Chapter, error) {
	var page struct {
		Queries map[string]json.RawMessage `json:"queries"`
	}
	if err := json.Unmarshal(data, &page); err != nil {
		return nil, fmt.Errorf("decode page data: %w", err)
	}
	for key, raw := range page.Queries {
		if !strings.HasPrefix(key, `["manga","detail",`) {
			continue
		}
		var series struct {
			Title  string  `json:"title"`
			Latest float64 `json:"latestChapter"`
		}
		if err := json.Unmarshal(raw, &series); err != nil {
			return nil, fmt.Errorf("decode series detail: %w", err)
		}
		if series.Latest <= 0 {
			return nil, nil
		}
		return []Chapter{{
			Target: target,
			Series: series.Title,
			Number: strconv.FormatFloat(series.Latest, 'f', -1, 64),
			URL:    target,
			Seen:   time.Now(),
		}}, nil
	}
	return nil, errors.New("page data has no series detail")
}

// parseBookSeries reads a schema.org BookSeries block (Rinko Comics and other
// sites that publish one). Other blocks yield no chapters.
func parseBookSeries(target string, data []byte) []Chapter {
	var series struct {
		Type  string `json:"@type"`
		Name  string `json:"name"`
		Parts []struct {
			Name     string          `json:"name"`
			URL      string          `json:"url"`
			Position json.RawMessage `json:"position"`
		} `json:"hasPart"`
	}
	if json.Unmarshal(data, &series) != nil || series.Type != "BookSeries" {
		return nil
	}
	now := time.Now()
	var out []Chapter
	for _, p := range series.Parts {
		// Prefer the number in the name: position counts entries, so it drifts
		// from the chapter number once a series has a "10.5".
		num := strings.Trim(string(p.Position), `"`)
		if m := chapterInName.FindStringSubmatch(p.Name); m != nil {
			num = m[1]
		}
		if _, err := ParseChapterNumber(num); err != nil {
			continue
		}
		out = append(out, Chapter{
			Target: target,
			Series: html.UnescapeString(series.Name),
			Number: num,
			URL:    p.URL,
			Seen:   now,
		})
	}
	return out
}
