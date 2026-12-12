# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](<http://keepachangelog.com/en/1.0.0/>)
and this project adheres to [Semantic Versioning](<http://semver.org/spec/v2.0.0.html>).

## [1.3.0]

### Changed
- Python 3.12: `pandas` fino alla 2.x (la 1.5 non ha wheel per 3.12), `SPARQLWrapper` fino alla 2.x, `lxml` fino alla 6.x; Python >=3.8

### Fixed
- `loaders`: `Iterable` da `collections.abc` (l'import da `collections` è stato tolto in Python 3.10)

## [1.1.7]

### Fixed
- XLSExtractor bug corrected


## [1.1.6] 

### Fixed
- elastic import errors trapped


## [1.1.5] First ooetl release

### Changed
- refactoring (renaming)


## [0.1.0] Initial release (old)

### Added
- initial commit, documentation (README), license, metadata
- tests