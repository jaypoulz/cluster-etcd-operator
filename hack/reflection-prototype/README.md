# CEO template dispatch and interface metadata experiment

This patch set narrows two reflective method-discovery operations so the Go
linker can discard unused code. It **does not eliminate reflection**. No CEO
runtime source, vendored dependency or installed Go SDK is modified by this branch.
The patches are applied to separate files through Go build overlays.

The source baseline is CEO `2213ae56cc37f3670e0ddd84c84ab40aeb2c2e23`
from release-5.0. The experiment uses stock Go 1.26.10, Linux/amd64 v2 and CGO
disabled. These settings differ from the shipping Red Hat Go/CGO/FIPS build.

## Source changes

| Patch | Change |
| --- | --- |
| [templates.patch](patches/templates.patch) | Replace variable-name template method lookup with constant-name calls for the 111 inventoried selectors. Keep the existing template engine and method-call behavior for those names. |
| [reflect-interface.patch](patches/reflect-interface.patch) | Add an experimental `reflect.InterfaceMethod` accessor sharing the existing interface-method implementation. It returns interface metadata without retrieving concrete method implementations. |
| [cmp.patch](patches/cmp.patch) | Use the metadata accessor in go-cmp's interface-formatting branch; retain the formatter. |

The template contract covers the recorded static inputs in CEO and its runtime
dependencies, including Cobra and net/trace. It does not guarantee arbitrary
external or future method names. Field and map lookup still use reflection.
`template-method-contract.json` records selectors and their source locations;
`inputs.json` pins the original patched files and template sources. Changed inputs
require a new inventory and dispatcher before this experiment can be reused.

The Go SDK changes are experimental APIs, not an upstream proposal or a production
CEO integration. A maintainable implementation needs toolchain support or a
different template/diagnostic integration. No cluster deployment has been tested.

## Prepare and compare

Requirements: Go 1.26.10, Python 3, Git, Make and the repository's build tools.
Use a shell with the Go 1.26.10 `bin` directory on PATH, then:

```sh
export GOROOT="$(go env GOROOT)" GOTOOLCHAIN=local
export CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOAMD64=v2 GOMAXPROCS=2
build_dir=$(mktemp -d)
python3 hack/reflection-prototype/prepare.py --goroot "$GOROOT" --output "$build_dir"

for variant in control preserving; do
  make build \
    GO_BUILD_PACKAGES_EXPANDED='./cmd/cluster-etcd-operator ./cmd/tnf-monitor ./cmd/tnf-setup-runner' \
    GO_BUILD_FLAGS="-p=2 -trimpath -buildvcs=false -overlay=$build_dir/$variant.json" \
    GO_BUILD_BINDIR="$build_dir/$variant/bin" \
    GO_LD_FLAGS='-ldflags "-X github.com/openshift/cluster-etcd-operator/pkg/version.versionFromGit=5.0.3-size-probe -X github.com/openshift/cluster-etcd-operator/pkg/version.commitFromGit=2213ae56c -X github.com/openshift/cluster-etcd-operator/pkg/version.gitTreeState=clean -X github.com/openshift/cluster-etcd-operator/pkg/version.buildDate=2026-12-10T00:00:00Z -X github.com/openshift/cluster-etcd-operator/pkg/version.majorFromGit=5"'
  GOFLAGS="-p=2 -overlay=$build_dir/$variant.json" \
    go test -mod=vendor ./pkg/... ./cmd/cluster-etcd-operator ./cmd/tnf-monitor ./cmd/tnf-setup-runner
done

GOFLAGS="-p=2 -overlay=$build_dir/preserving.json" \
  go test reflect -run TestInterfaceMethodMetadataCompatibility -count=1
```

Only the three non-OTE runtime commands belong to this experiment's dependency
and template contract. Both builds use the same fixed version/date for comparison.
`prepare.py` checks input hashes and writes overlays outside the checkout/SDK;
the original source files remain unchanged.

## Recorded results

| Measurement | Matched control | Preserving variant | Reduction |
| --- | ---: | ---: | ---: |
| Three runtime executables | 362,382,962 B | 221,209,601 B | 141,173,361 B |
| OTE-free image layers, compressed | 210,665,534 B | 169,098,219 B | 41,567,315 B (39.64 MiB) |

Layer results use matched repacks with the OTE binary excluded from both variants,
the three executable replacements and unchanged remaining members/base layers.
These are measured differences against a rebuilt control, not shipping-image
size guarantees. This branch does not package the original image layers or binaries.

Prior local verification passed for both variants: 1,403 CEO tests/subtests across
39 packages, 710 upstream go-cmp cases and 405 Cobra cases. The patched reflect
suite passed 474 cases; its allocation test skipped itself with GOMAXPROCS=2.
Fixtures covered template methods/errors, four IPv4/IPv6 pod renders, 53 paired
CLI invocations and net/trace HTML output. The CEO compatibility fixture is included
under `pkg/operator/ceohelpers`; the new accessor fixture is installed by the overlay.
No race-detector, release-toolchain or cluster-lifecycle validation is claimed.
