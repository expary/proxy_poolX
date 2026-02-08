module proxy_pool

go 1.22

require (
	gopkg.in/yaml.v3 v3.0.1
	modernc.org/sqlite v1.33.1
)

replace gopkg.in/yaml.v3 => ./third_party/gopkg.in/yaml.v3

replace modernc.org/sqlite => ./third_party/modernc.org/sqlite
