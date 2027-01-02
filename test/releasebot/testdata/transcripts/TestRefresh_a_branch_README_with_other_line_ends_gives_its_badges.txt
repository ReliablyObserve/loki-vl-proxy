$ releasebot prepare --version 2.62.1 --tests 7 --coverage 80 --lines 1000
exit 0
-- stdout
release metadata commit 7e758911738cbae0f9824db96c18732d486263fc on release/metadata-v2.62.1, on main 2a7feac4 (attempt 1)
-- calls
["git [GH_TOKEN,GIT_AUTH_TOKEN]","-c","credential.helper=","-c","credential.helper=!f() { test \"$1\" = get \u0026\u0026 printf \"username=x-access-token\\npassword=%s\\n\" \"${GIT_AUTH_TOKEN}\"; }; f","fetch","--force","--tags","origin","main"]
["git [GH_TOKEN]","rev-parse","origin/main"]
["git [GH_TOKEN]","reset","--hard","-q","2a7feac4a966f38a5630ce98195288a5e8d239f3"]
["bash [GH_TOKEN]","$SCRIPTS/sync_release_metadata.sh","2.62.1","","7","80","1000",".","o/r"]
["git [GH_TOKEN]","-c","core.quotepath=false","tag","--list"]
["git [GH_TOKEN]","-c","core.quotepath=false","tag","--list"]
["git [GH_TOKEN]","-c","core.quotepath=false","tag","--list"]
["git [GH_TOKEN]","-c","core.quotepath=false","log","-1","--format=%cd","--date=format-local:%Y-%m-%d","v2.62.1"]
["git [GH_TOKEN]","show","v2.62.0:CHANGELOG.md"]
["git [GH_TOKEN]","show","v2.62.1:CHANGELOG.md"]
["git [GH_TOKEN]","diff","--name-only","--","CHANGELOG.md","README.md","docs/observability.md","charts/loki-vl-proxy/Chart.yaml"]
["gh [GH_TOKEN]","api","-X","DELETE","repos/o/r/git/refs/heads/release/metadata-tmp-2.62.1"]
["bash [GH_TOKEN]","$BIN/commit_via_api.sh","o/r","release/metadata-tmp-2.62.1","2a7feac4a966f38a5630ce98195288a5e8d239f3","docs: sync release metadata for v2.62.1","CHANGELOG.md","README.md","charts/loki-vl-proxy/Chart.yaml"]
["gh [GH_TOKEN]","api","repos/o/r/git/ref/heads/release/metadata-v2.62.1"]
["gh [GH_TOKEN]","api","-X","POST","repos/o/r/git/refs","-f","ref=refs/heads/release/metadata-v2.62.1","-f","sha=7e758911738cbae0f9824db96c18732d486263fc"]
["gh [GH_TOKEN]","api","-X","DELETE","repos/o/r/git/refs/heads/release/metadata-tmp-2.62.1"]
["git [GH_TOKEN,GIT_AUTH_TOKEN]","-c","credential.helper=","-c","credential.helper=!f() { test \"$1\" = get \u0026\u0026 printf \"username=x-access-token\\npassword=%s\\n\" \"${GIT_AUTH_TOKEN}\"; }; f","fetch","--force","--tags","origin","main"]
["git [GH_TOKEN]","rev-parse","origin/main"]
-- origin refs
refs/heads/main 2a7feac4a966f38a5630ce98195288a5e8d239f3
refs/heads/release/metadata-v2.62.1 7e758911738cbae0f9824db96c18732d486263fc
refs/tags/v2.62.0 688b291221a0aec504bf80d141e37b20f4208489
refs/tags/v2.62.1 2e3a2242e061cd8acdba04d554369ee5572ecc13
-- pull requests
[{"number":100,"headRefName":"release/metadata-v2.62.1","state":"OPEN","author":{"login":"szibis"},"isCrossRepository":false}]
-- working tree
M CHANGELOG.md
 M README.md
 M charts/loki-vl-proxy/Chart.yaml
$ releasebot refresh
exit 0
-- stdout
#100: regenerated release/metadata-v2.62.1 on main 7c98ea25 as 5ea00b47291d51d42a20cf122c0c7001c8ff39e8
-- calls
["gh [GH_TOKEN]","pr","list","--repo","o/r","--base","main","--state","open","--limit","100","--json","number,headRefName,author,isCrossRepository"]
["git [GH_TOKEN,GIT_AUTH_TOKEN]","-c","credential.helper=","-c","credential.helper=!f() { test \"$1\" = get \u0026\u0026 printf \"username=x-access-token\\npassword=%s\\n\" \"${GIT_AUTH_TOKEN}\"; }; f","fetch","--force","--tags","origin","main"]
["git [GH_TOKEN]","rev-parse","origin/main"]
["git [GH_TOKEN,GIT_AUTH_TOKEN]","-c","credential.helper=","-c","credential.helper=!f() { test \"$1\" = get \u0026\u0026 printf \"username=x-access-token\\npassword=%s\\n\" \"${GIT_AUTH_TOKEN}\"; }; f","fetch","--force","origin","release/metadata-v2.62.1:refs/remotes/origin/release/metadata-v2.62.1"]
["git [GH_TOKEN]","reset","--hard","-q","7c98ea25fdcdbe2534f0b4d015b15b9a48ca8307"]
["bash [GH_TOKEN]","$SCRIPTS/sync_release_metadata.sh","2.62.1","","","","",".","o/r"]
["git [GH_TOKEN]","-c","core.quotepath=false","tag","--list"]
["git [GH_TOKEN]","-c","core.quotepath=false","tag","--list"]
["git [GH_TOKEN]","-c","core.quotepath=false","tag","--list"]
["git [GH_TOKEN]","-c","core.quotepath=false","log","-1","--format=%cd","--date=format-local:%Y-%m-%d","v2.62.1"]
["git [GH_TOKEN]","show","v2.62.0:CHANGELOG.md"]
["git [GH_TOKEN]","show","v2.62.1:CHANGELOG.md"]
["git [GH_TOKEN]","diff","--name-only","--","CHANGELOG.md","README.md","docs/observability.md","charts/loki-vl-proxy/Chart.yaml"]
["git [GH_TOKEN]","show","origin/release/metadata-v2.62.1:README.md"]
["git [GH_TOKEN]","diff","--name-only","--","CHANGELOG.md","README.md","docs/observability.md","charts/loki-vl-proxy/Chart.yaml"]
["git [GH_TOKEN]","diff","--quiet","origin/release/metadata-v2.62.1","--","CHANGELOG.md","README.md","docs/observability.md","charts/loki-vl-proxy/Chart.yaml"]
["gh [GH_TOKEN]","api","-X","DELETE","repos/o/r/git/refs/heads/release/metadata-tmp-2.62.1"]
["bash [GH_TOKEN]","$BIN/commit_via_api.sh","o/r","release/metadata-tmp-2.62.1","7c98ea25fdcdbe2534f0b4d015b15b9a48ca8307","docs: sync release metadata for v2.62.1","CHANGELOG.md","README.md","charts/loki-vl-proxy/Chart.yaml"]
["gh [GH_TOKEN]","api","repos/o/r/git/ref/heads/release/metadata-v2.62.1"]
["gh [GH_TOKEN]","api","-X","PATCH","repos/o/r/git/refs/heads/release/metadata-v2.62.1","-f","sha=5ea00b47291d51d42a20cf122c0c7001c8ff39e8","-F","force=true"]
["gh [GH_TOKEN]","api","-X","DELETE","repos/o/r/git/refs/heads/release/metadata-tmp-2.62.1"]
["gh [GH_TOKEN]","pr","view","100","--repo","o/r","--json","state"]
-- origin refs
refs/heads/main 7c98ea25fdcdbe2534f0b4d015b15b9a48ca8307
refs/heads/release/metadata-v2.62.1 5ea00b47291d51d42a20cf122c0c7001c8ff39e8
refs/tags/v2.62.0 688b291221a0aec504bf80d141e37b20f4208489
refs/tags/v2.62.1 2e3a2242e061cd8acdba04d554369ee5572ecc13
-- pull requests
[{"number":100,"headRefName":"release/metadata-v2.62.1","state":"OPEN","author":{"login":"szibis"},"isCrossRepository":false}]
-- working tree
M CHANGELOG.md
 M README.md
 M charts/loki-vl-proxy/Chart.yaml
