.PHONY: doc doc-serve doc-check doc-clean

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
