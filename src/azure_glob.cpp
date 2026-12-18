#include "azure_filesystem.hpp"

namespace duckdb_azure {

//! The code point of the (UTF-8 encoded) character at pos, and its length in bytes. A byte that does not start a valid
//! character is a character of its own.
static int32_t GlobCharacter(const std::string &data, idx_t pos, idx_t &char_len) {
	auto byte = static_cast<unsigned char>(data[pos]);
	char_len = 1;
	if (byte < 0x80) {
		return byte;
	}
	idx_t extra;
	int32_t codepoint;
	if ((byte & 0xE0) == 0xC0) {
		extra = 1;
		codepoint = byte & 0x1F;
	} else if ((byte & 0xF0) == 0xE0) {
		extra = 2;
		codepoint = byte & 0x0F;
	} else if ((byte & 0xF8) == 0xF0) {
		extra = 3;
		codepoint = byte & 0x07;
	} else {
		return byte;
	}
	if (pos + extra >= data.size()) {
		return byte;
	}
	for (idx_t i = 1; i <= extra; i++) {
		auto next = static_cast<unsigned char>(data[pos + i]);
		if ((next & 0xC0) != 0x80) {
			return byte;
		}
		codepoint = (codepoint << 6) | (next & 0x3F);
	}
	char_len = extra + 1;
	return codepoint;
}

static bool GlobMatchesBracket(int32_t s, const std::string &pattern, idx_t &pidx, bool &valid_pattern) {
	const auto plen = pattern.size();
	if (pidx == plen) {
		valid_pattern = false;
		return false;
	}
	// if the first character is an exclamation mark we need to invert our logic
	bool invert = false;
	if (pattern[pidx] == '!') {
		invert = true;
		pidx++;
	}
	bool found_match = invert;
	idx_t start_pos = pidx;
	bool found_closing_bracket = false;
	while (pidx < plen) {
		idx_t p_len;
		auto p = GlobCharacter(pattern, pidx, p_len);
		// if the first character is a closing bracket, we match it literally, otherwise it ends the bracket
		if (p == ']' && pidx > start_pos) {
			found_closing_bracket = true;
			pidx++;
			break;
		}
		if (pidx + p_len >= plen) {
			// no next character!
			break;
		}
		bool matches;
		if (pattern[pidx + p_len] == '-' && pidx + p_len + 1 < plen && pattern[pidx + p_len + 1] != ']') {
			// range
			idx_t next_len;
			auto next_char = GlobCharacter(pattern, pidx + p_len + 1, next_len);
			matches = s >= p && s <= next_char;
			pidx += p_len + 1 + next_len;
		} else {
			matches = p == s;
			pidx += p_len;
		}
		if (found_match == invert && matches) {
			found_match = !invert;
		}
	}
	if (!found_closing_bracket) {
		valid_pattern = false;
		return false;
	}
	valid_pattern = true;
	return found_match;
}

bool GlobMatch(const std::string &string, const std::string &pattern) {
	const auto slen = string.size();
	const auto plen = pattern.size();
	idx_t sidx = 0;
	idx_t pidx = 0;
	idx_t star_pidx = 0;
	idx_t star_sidx = 0;
	bool has_star = false;
	while (sidx < slen) {
		bool matched = false;
		idx_t next_pidx = pidx;
		idx_t match_len = 1;
		if (pidx < plen) {
			auto p = pattern[pidx];
			switch (p) {
			case '*': {
				// asterisk: match any set of characters
				pidx++;
				while (pidx < plen && pattern[pidx] == '*') {
					pidx++;
				}
				// if the asterisk is the last character, the pattern always matches
				if (pidx == plen) {
					return true;
				}
				has_star = true;
				star_pidx = pidx;
				star_sidx = sidx;
				continue;
			}
			case '?':
				// matches any single character, which can consist of multiple bytes
				GlobCharacter(string, sidx, match_len);
				matched = true;
				next_pidx = pidx + 1;
				break;
			case '[': {
				next_pidx = pidx + 1;
				bool valid_pattern;
				auto character = GlobCharacter(string, sidx, match_len);
				matched = GlobMatchesBracket(character, pattern, next_pidx, valid_pattern);
				if (!valid_pattern) {
					return false;
				}
				break;
			}
			case '\\':
				// escape character, next character needs to match literally
				pidx++;
				if (pidx == plen) {
					return false;
				}
				matched = string[sidx] == pattern[pidx];
				next_pidx = pidx + 1;
				break;
			default:
				matched = string[sidx] == p;
				next_pidx = pidx + 1;
				break;
			}
		}
		if (matched) {
			sidx += match_len;
			pidx = next_pidx;
			continue;
		}
		if (!has_star) {
			return false;
		}
		// backtrack: the last '*' consumes one more character and we retry from there
		idx_t star_char_len;
		GlobCharacter(string, star_sidx, star_char_len);
		star_sidx += star_char_len;
		sidx = star_sidx;
		pidx = star_pidx;
	}
	while (pidx < plen && pattern[pidx] == '*') {
		pidx++;
	}
	// we are finished only if we have consumed the full pattern
	return pidx == plen;
}

} // namespace duckdb_azure
