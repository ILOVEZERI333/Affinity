package scraper

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const comixPage = `<script type="application/json" id="initial-data">{"queries":{
"[\"manga\",\"recommended\",\"ab1\"]":{"items":[{"latestChapter":999}]},
"[\"manga\",\"detail\",\"ab1\"]":{"title":"Some Series","latestChapter":%s}}}</script>`

func TestParseSeriesPage(t *testing.T) {
	const link = "https://site.example/title/ab1-some-series"
	bookSeries := `<script type="application/ld+json">{"@type":"BreadcrumbList"}</script>
<script type='application/ld+json'>{"@type":"BookSeries","name":"Tom &amp; Co","hasPart":[
{"name":"Tom Chapter 10","url":"https://site.example/c/10","position":"10"},
{"name":"Tom Chapter 10.5","url":"https://site.example/c/10-5","position":"11"},
{"name":"Extra","url":"https://site.example/c/x","position":12}]}</script>`

	for _, tc := range []struct {
		name, body, series string
		numbers            []string
	}{
		{"comix newest only, ignoring recommendations", strings.Replace(comixPage, "%s", "91.1", 1), "Some Series", []string{"91.1"}},
		{"comix without chapters", strings.Replace(comixPage, "%s", "0", 1), "", nil},
		{"book series", bookSeries, "Tom & Co", []string{"10", "10.5", "12"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NewEngine("").ParseChapters(link, []byte(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			var numbers []string
			for _, ch := range got {
				numbers = append(numbers, ch.Number)
				if ch.Series != tc.series || ch.Target != link {
					t.Errorf("got series %q target %q", ch.Series, ch.Target)
				}
			}
			if strings.Join(numbers, ",") != strings.Join(tc.numbers, ",") {
				t.Errorf("numbers = %v, want %v", numbers, tc.numbers)
			}
		})
	}
}

// A page with nothing recognisable (a bot check, a moved domain) must be an
// error, so it backs off and is logged instead of looking like "no news".
func TestParseSeriesPageUnrecognised(t *testing.T) {
	if _, err := NewEngine("").ParseChapters("https://site.example/x", []byte("<html>moved</html>")); err == nil {
		t.Fatal("expected an error")
	}
}

func TestPollSeriesLinkAnnouncesByName(t *testing.T) {
	latest, posted := "5", ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			b, _ := io.ReadAll(r.Body)
			posted = string(b)
			return
		}
		io.WriteString(w, strings.Replace(comixPage, "%s", latest, 1))
	}))
	defer srv.Close()

	e := NewEngine(srv.URL + "/hook") // no SourceURL: the target is the link
	link := srv.URL + "/title/ab1"
	e.SetTargets([]string{link})
	for _, n := range []string{"5", "6"} {
		latest = n
		if err := e.pollTarget(context.Background(), link); err != nil {
			t.Fatal(err)
		}
	}
	if !strings.Contains(posted, "Some Series — Chapter 6") {
		t.Errorf("webhook payload = %s", posted)
	}
}
