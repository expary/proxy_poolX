package server

import (
	"errors"
	"os"
	"strings"

	"gopkg.in/yaml.v3"

	"proxy_pool/pool"
)

type Router struct {
	rules []Rule
}

type RulesFile struct {
	Rules []Rule `yaml:"rules" json:"rules"`
}

type Rule struct {
	Match     Match  `yaml:"match" json:"match"`
	Strategy  string `yaml:"strategy" json:"strategy"`
	ProxyType string `yaml:"proxy_type" json:"proxy_type"`
	Action    string `yaml:"action" json:"action"`
}

type Match struct {
	Domain string `yaml:"domain" json:"domain"`
}

type Decision struct {
	Action    string
	ProxyType string
	Strategy  pool.SelectStrategy
}

func LoadRouter(path string) (Router, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Router{}, err
	}
	var rf RulesFile
	if err := yaml.Unmarshal(b, &rf); err != nil {
		return Router{}, err
	}
	for i := range rf.Rules {
		rf.Rules[i].Match.Domain = strings.TrimSpace(strings.ToLower(rf.Rules[i].Match.Domain))
		rf.Rules[i].ProxyType = strings.TrimSpace(strings.ToLower(rf.Rules[i].ProxyType))
		rf.Rules[i].Strategy = strings.TrimSpace(strings.ToLower(rf.Rules[i].Strategy))
		rf.Rules[i].Action = strings.TrimSpace(strings.ToLower(rf.Rules[i].Action))
	}
	return Router{rules: rf.Rules}, nil
}

func (r Router) Decide(host string) (Decision, error) {
	host = strings.ToLower(strings.TrimSpace(host))
	host = strings.TrimSuffix(host, ".")
	if host == "" {
		return Decision{}, errors.New("empty host")
	}

	for _, rule := range r.rules {
		if rule.Match.Domain == "" {
			continue
		}
		if !domainMatch(host, rule.Match.Domain) {
			continue
		}
		return ruleDecision(rule), nil
	}
	return Decision{
		Action:    "proxy",
		ProxyType: "",
		Strategy:  pool.StrategyWeighted,
	}, nil
}

func ruleDecision(rule Rule) Decision {
	d := Decision{
		Action:    "proxy",
		ProxyType: rule.ProxyType,
		Strategy:  pool.StrategyWeighted,
	}
	if rule.Action != "" {
		d.Action = rule.Action
	}
	switch rule.Strategy {
	case string(pool.StrategyLowLatency):
		d.Strategy = pool.StrategyLowLatency
	case string(pool.StrategyStableFirst):
		d.Strategy = pool.StrategyStableFirst
	case string(pool.StrategyWeighted), "":
		d.Strategy = pool.StrategyWeighted
	default:
		d.Strategy = pool.StrategyWeighted
	}
	switch rule.ProxyType {
	case "http", "socks5", "":
	default:
		d.ProxyType = ""
	}
	return d
}

func domainMatch(host, domain string) bool {
	if domain == "*" {
		return true
	}
	if host == domain {
		return true
	}
	return strings.HasSuffix(host, "."+domain)
}
