.PHONY: doc doc-serve doc-check doc-clean publish-dry-run publish

# Build the tutorial site into site/public (same command the CI build-site job runs).
doc:
	cd site && zola build

# Serve the tutorial site locally with live reload, for editing chapters.
doc-serve:
	cd site && zola serve

# Validate the site (templates, internal links) without writing any output.
doc-check:
	cd site && zola check

doc-clean:
	rm -rf site/public

# Validates both publishable crates (showcase is publish = false, deliberately skipped) without
# uploading anything. Note: redrop's dry run can only succeed once redrop-macros is actually live
# on crates.io at the version redrop depends on -- that's a real registry lookup even in --dry-run.
publish-dry-run:
	cargo publish -p redrop-macros --dry-run
	cargo publish -p redrop --dry-run

# Publishes redrop-macros first, then redrop, in that order -- redrop depends on redrop-macros,
# so it must exist on crates.io before redrop can be published. Requires `cargo login` with a
# crates.io API token first. Irreversible: a published version can be yanked but never deleted or
# overwritten, so double check the version number and CHANGELOG before running this.
publish:
	cargo publish -p redrop-macros
	cargo publish -p redrop
