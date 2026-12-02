#!/usr/bin/env bash
# Print the section of CHANGELOG.md of the version of the tag TAG (v1.0.0
# is the section "## [1.0.0] - <date>"), with no heading, no link
# references and no blank lines around it: the notes of its GitHub release.
# Fails if the section is missing or has nothing in it.
#
# Usage: .github/changelog-notes.sh TAG [CHANGELOG]
set -euo pipefail

[ $# = 1 ] || [ $# = 2 ] || { echo "usage: changelog-notes.sh TAG [CHANGELOG]" >&2; exit 2; }
version=${1#v}
changelog=${2:-CHANGELOG.md}
[ -f "$changelog" ] || { echo "no $changelog" >&2; exit 1; }

# The lines after the heading of the version up to the next "## " heading;
# link references ("[1.0.0]: https://...") go, and so do the blank lines
# at both ends.
notes=$(awk -v heading="## [$version]" '
	/^## / {
		if (found) exit
		found = index($0, heading) == 1 &&
			(length($0) == length(heading) || substr($0, length(heading) + 1, 1) == " ")
		next
	}
	found && !/^\[[^]]+\]: / { print }
' "$changelog")

if ! grep -q '[^[:space:]]' <<<"$notes"; then
	echo "$changelog has no section \"## [$version]\", or it is empty" >&2
	exit 1
fi
# $(...) dropped the trailing blank lines; drop the leading ones.
sed '/[^[:space:]]/,$!d' <<<"$notes"
