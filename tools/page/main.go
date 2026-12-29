// page는 관제 화면에 실제 실행 기록과 측정 결과를 넣어 혼자 열리는 데모 페이지를 만든다.
//
//	go run ./tools/page
package main

import (
	"fmt"
	"os"
	"strings"
)

func main() {
	read := func(p string) string {
		b, err := os.ReadFile(p)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return string(b)
	}
	// JSON 안의 "</script>"가 페이지를 깨뜨리지 못하게 한다.
	data := func(p string) string { return strings.ReplaceAll(strings.TrimSpace(read(p)), "<", `\u003c`) }
	page := strings.Replace(read("internal/api/dashboard.html"), "<!--STORY-->",
		read("tools/page/story.html")+"<script>window.REC="+data("docs/recording.json")+";window.BENCH="+data("docs/bench.json")+"</script>", 1)
	if err := os.WriteFile("docs/index.html", []byte(page), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
