# Changelog

All notable changes to this project will be documented in this file. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

Versioning for this project is based on [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## v0.1.4 - 2026-12-23

### Feature

- Add `skip_n` method for convenience.


## v0.1.3 - 2026-12-23

### Feature

- Add `skip` method as a wrapper around `try_push(None)` for the chunked API.

## v0.1.2 - 2026-12-22

### Bug Fix

- Fix incorrect size hints being returned by `ChunkedDataIter`.

## v0.1.1 - 2026-12-22

### Bug Fix

- Fix a bug around `prune` causing it to incorrectly shift chunks when there were empty values.

## v0.1.0 - 2026-08-02

Version bump to fix a bit of doc wording + move it to first minor version.

## v0.0.1 - 2026-07-21

### Changes

Simple version bump to bring it out of "alpha".

## v0.0.15-alpha - 2026-05-31

### Changes

- Bump Rust version to 2024.

## v0.0.14-alpha - 2025-01-26

### Changes

- `ChunkedData::iter_along_base` now returns elements if the base time slice is smaller than the stored data.

## v0.0.13-alpha - 2025-01-25

### Changes

- Renamed the `into_iter` function to `into_owned_iter` to avoid confusion.

### Bugs

Fix a bunch of clippy warnings.

## v0.0.12-alpha - 2025-01-20

### Features

- Add a helper function to only shrink the chunk.

## v0.0.11-alpha - 2025-01-20

### Features

- Add a helper function to additionally shrink the chunk when pruning.

## v0.0.10-alpha - 2025-01-18

### Features

- Make the iterator reversible.

## v0.0.9-alpha - 2025-01-18

### Features

- Add `no_elements` function for convenience.

## v0.0.8-alpha - 2025-01-18

### Features

- Add `last` and `first` functions for convenience.

## v0.0.7-alpha - 2025-01-17

### Bugs

- Fix bug around setting next index internally after pruning

## v0.0.6-alpha - 2025-01-16

### Bugs

- Fix bug around pruning indices that are low causing a subtraction underflow.

## v0.0.5-alpha - 2025-01-12

### Changes

- Enable `clone`.

## v0.0.4-alpha - 2025-01-11

### Changes

- `push` has been renamed to `try_push`; `push` now only accepts a value of type `D`.

### Features

- Some extra functions added for more fine-grain control.

## v0.0.3-alpha - 2025-01-11

### Features

- Add `Debug` trait to relevant types.

## v0.0.2-alpha - 2025-01-11

### Changes

- A few functions have been renamed.
- Some documentation added/tweaked.

### Features

- `iter_along_base` added for convenience.

## v0.0.1-alpha - 2025-01-11

Initial base release.
