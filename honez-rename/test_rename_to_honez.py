"""Tests of rename_to_honez.py: `python3 -m unittest discover honez-rename`."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from rename_to_honez import (  # noqa: E402
    FileKind,
    Rename,
    Renamer,
    apply,
    crate_names,
    planned_renames,
)

CRATE_NAMES = [
    "zenoh-buffers",
    "zenoh_buffers",
    "zenoh-link",
    "zenoh_link",
    "zenoh-link-tcp",
    "zenoh_link_tcp",
    "zenoh-links",
    "zenoh-plugin-rest",
    "zenoh_plugin_rest",
    "zenoh-protocol",
    "zenoh_protocol",
    "zenoh-test",
    "zenoh_test",
    "zenohd",
]


def renamed(text: str, kind: FileKind) -> str:
    return Renamer(CRATE_NAMES).text(textwrap.dedent(text), kind)


class RustTextTest(unittest.TestCase):
    def test_renames_the_crate_paths(self) -> None:
        self.assertEqual(
            renamed(
                """\
                use zenoh::Wait;
                use zenoh_buffers::ZBuf;
                let session = ::zenoh::open(config);
                #[zenoh_macros::unstable]
                tracing::error!(target: "zenoh::bug", "message");
                /// See [`zenoh::Session`].
                let binary = env!("CARGO_BIN_EXE_zenohd");
                """,
                FileKind.RUST,
            ),
            textwrap.dedent(
                """\
                use honez::Wait;
                use honez_buffers::ZBuf;
                let session = ::honez::open(config);
                #[zenoh_macros::unstable]
                tracing::error!(target: "honez::bug", "message");
                /// See [`honez::Session`].
                let binary = env!("CARGO_BIN_EXE_honezd");
                """
            ),
        )

    def test_renames_the_module_zenoh_of_the_protocol(self) -> None:
        self.assertEqual(
            renamed(
                """\
                pub mod zenoh;
                use zenoh_protocol::{
                    network::Push,
                    zenoh::{self, PushBody},
                };
                use crate::{self as zenoh, api::Encoding};
                let body = zenoh_protocol::zenoh::Put::default();
                """,
                FileKind.RUST,
            ),
            textwrap.dedent(
                """\
                pub mod honez;
                use honez_protocol::{
                    network::Push,
                    honez::{self, PushBody},
                };
                use crate::{self as honez, api::Encoding};
                let body = honez_protocol::honez::Put::default();
                """
            ),
        )

    def test_renames_an_extern_crate(self) -> None:
        self.assertEqual(
            renamed("extern crate zenoh;\nextern crate zenoh_test;\n", FileKind.RUST),
            "extern crate honez;\nextern crate honez_test;\n",
        )

    def test_keeps_a_variable_called_zenoh(self) -> None:
        text = "let zenoh = honez::open(config).wait();\nzenoh.close();\n"
        self.assertEqual(renamed(text, FileKind.RUST), text)

    def test_keeps_the_names_of_the_protocol(self) -> None:
        text = textwrap.dedent(
            """\
            pub const PROTOCOL_SINGLE_STREAM: &[u8] = b"zenoh";
            0u16 => "zenoh/bytes",
            const GROUP_PREFIX: &str = "zenoh/ext/net/group";
            let zid = ZenohId::rand();
            std::env::var("ZENOH_CONFIG");
            const VALUE: &str = "zenoh";
            format!("{id}.zenoh")
            let f1 = "zenoh-test-auth-usrpwd.txt";
            // Copyright: ZettaScale Zenoh Team, <zenoh@zettascale.tech>
            // The zenoh session of a peer.
            """
        )
        self.assertEqual(renamed(text, FileKind.RUST), text)

    def test_keeps_the_urls(self) -> None:
        text = (
            "// https://github.com/eclipse-zenoh/zenoh/pull/2289\n"
            "/// [docs](https://docs.rs/zenoh-buffers/latest/zenoh_buffers/)\n"
        )
        self.assertEqual(renamed(text, FileKind.RUST), text)

    def test_renames_the_library_prefixes(self) -> None:
        self.assertEqual(
            renamed(
                """\
                pub static ref PLUGIN_PREFIX: String = "zenoh_plugin_".to_string();
                const BACKEND_LIB_PREFIX: &str = "zenoh_backend_";
                """,
                FileKind.RUST,
            ),
            textwrap.dedent(
                """\
                pub static ref PLUGIN_PREFIX: String = "honez_plugin_".to_string();
                const BACKEND_LIB_PREFIX: &str = "honez_backend_";
                """
            ),
        )

    def test_renames_the_prefix_of_the_features_of_the_crate(self) -> None:
        self.assertEqual(
            renamed(
                """\
                concat_enabled_features!(prefix = "zenoh", features = []);
                " zenoh/auth_pubkey",
                """,
                FileKind.RUST,
            ),
            textwrap.dedent(
                """\
                concat_enabled_features!(prefix = "honez", features = []);
                " honez/auth_pubkey",
                """
            ),
        )

    def test_renames_a_crate_name_in_a_string(self) -> None:
        self.assertEqual(
            renamed('"cargo run --manifest-path io/zenoh-links/zenoh-link-tcp/Cargo.toml"', FileKind.RUST),
            '"cargo run --manifest-path io/honez-links/honez-link-tcp/Cargo.toml"',
        )


class ManifestTest(unittest.TestCase):
    def test_renames_the_crate_zenoh(self) -> None:
        self.assertEqual(
            renamed(
                """\
                [workspace]
                members = ["zenoh", "zenoh-ext", "zenohd"]

                [package]
                name = "zenoh"
                keywords = ["zenoh", "pub-sub"]
                repository = "https://github.com/eclipse-zenoh/zenoh"
                homepage = "http://zenoh.io"
                description = "Internal crate for zenoh."

                [dependencies]
                zenoh = { version = "=1.10.2", path = "../zenoh", default-features = false }
                renamed = { package = "zenoh", path = "../../zenoh/" }
                zenoh-buffers = { path = "../commons/zenoh-buffers" }

                [dependencies.zenoh]
                path = "zenoh"

                [features]
                shared-memory = ["zenoh/shared-memory", "zenoh?/unstable", "dep:zenoh", "zenoh-buffers/std"]
                """,
                FileKind.MANIFEST,
            ),
            textwrap.dedent(
                """\
                [workspace]
                members = ["honez", "zenoh-ext", "honezd"]

                [package]
                name = "honez"
                keywords = ["honez", "pub-sub"]
                repository = "https://github.com/Peppy-bot/honez"
                homepage = "http://zenoh.io"
                description = "Internal crate for zenoh."

                [dependencies]
                honez = { version = "=1.10.2", path = "../honez", default-features = false }
                renamed = { package = "honez", path = "../../honez/" }
                honez-buffers = { path = "../commons/honez-buffers" }

                [dependencies.honez]
                path = "honez"

                [features]
                shared-memory = ["honez/shared-memory", "honez?/unstable", "dep:honez", "honez-buffers/std"]
                """
            ),
        )


class LockTest(unittest.TestCase):
    def test_renames_the_packages(self) -> None:
        self.assertEqual(
            renamed(
                """\
                [[package]]
                name = "zenoh"
                dependencies = [
                 "zenoh 1.10.2",
                 "zenoh-buffers",
                ]
                """,
                FileKind.LOCK,
            ),
            textwrap.dedent(
                """\
                [[package]]
                name = "honez"
                dependencies = [
                 "honez 1.10.2",
                 "honez-buffers",
                ]
                """
            ),
        )


class OtherTextTest(unittest.TestCase):
    def test_renames_the_cargo_arguments_and_the_binary(self) -> None:
        self.assertEqual(
            renamed(
                """\
                run: cargo nextest run -p zenoh -F test
                run: cargo build --package=zenoh -p zenohd -p zenoh-plugin-rest
                default-filter = "package(zenoh) and test(regions)"
                COPY --from=build /src/target/release/libzenoh_plugin_rest.so /libzenoh_plugin_rest.so
                ENTRYPOINT ["/zenohd"]
                """,
                FileKind.OTHER,
            ),
            textwrap.dedent(
                """\
                run: cargo nextest run -p honez -F test
                run: cargo build --package=honez -p honezd -p honez-plugin-rest
                default-filter = "package(honez) and test(regions)"
                COPY --from=build /src/target/release/libhonez_plugin_rest.so /libhonez_plugin_rest.so
                ENTRYPOINT ["/honezd"]
                """
            ),
        )

    def test_keeps_the_text_that_names_zenoh(self) -> None:
        text = "/// WARNING: this id must be unique in your zenoh network.\n"
        self.assertEqual(renamed(text, FileKind.OTHER), text)


class PathTest(unittest.TestCase):
    def test_renames_the_directories_and_the_files_of_the_crates(self) -> None:
        renamer = Renamer(CRATE_NAMES)
        for path, new_path in [
            ("zenoh/src/lib.rs", "honez/src/lib.rs"),
            ("commons/zenoh-protocol/src/zenoh/mod.rs", "commons/honez-protocol/src/honez/mod.rs"),
            ("commons/zenoh-protocol/src/zenoh.rs", "commons/honez-protocol/src/honez.rs"),
            ("io/zenoh-links/zenoh-link-tcp/Cargo.toml", "io/honez-links/honez-link-tcp/Cargo.toml"),
            ("zenohd/.service/zenohd.service", "honezd/.service/honezd.service"),
            ("zenohd/.rpm/zenoh-router.spec", "honezd/.rpm/zenoh-router.spec"),
            ("zenoh-dragon.png", "zenoh-dragon.png"),
            ("README.md", "README.md"),
        ]:
            with self.subTest(path=path):
                self.assertEqual(renamer.path(path), new_path)


def git(root: Path, *arguments: str) -> None:
    subprocess.run(["git", "-C", str(root), *arguments], check=True, capture_output=True)


class TreeTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        files = {
            "Cargo.toml": '[workspace]\nmembers = ["zenoh", "commons/zenoh-buffers"]\n',
            "zenoh/Cargo.toml": (
                '[package]\nname = "zenoh"\n\n[dependencies]\n'
                'zenoh-buffers = { path = "../commons/zenoh-buffers" }\n'
            ),
            "zenoh/src/lib.rs": "pub use zenoh_buffers::ZBuf;\n",
            "commons/zenoh-buffers/Cargo.toml": '[package]\nname = "zenoh-buffers"\n',
            "commons/zenoh-buffers/src/lib.rs": "pub struct ZBuf;\n",
            "DEFAULT_CONFIG.json5": "{}\n",
            "honez-rename/notes.md": "zenoh::Session stays here.\n",
            "PEPPY.md": "`zenoh::` becomes `honez::`.\n",
        }
        for path, text in files.items():
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            (self.root / path).write_text(text)
        os.symlink("../DEFAULT_CONFIG.json5", self.root / "zenoh/DEFAULT_CONFIG.json5")
        os.symlink("../zenoh/src/lib.rs", self.root / "commons/zenoh-buffers/zenoh-lib.rs")
        git(self.root, "init", "-q")
        git(self.root, "add", "-A")

    def test_finds_the_crate_names_of_the_tree(self) -> None:
        files = [
            "Cargo.toml",
            "zenoh/Cargo.toml",
            "commons/zenoh-buffers/Cargo.toml",
        ]
        self.assertEqual(
            crate_names(self.root, files), ["zenoh-buffers", "zenoh_buffers"]
        )

    def test_finds_the_crate_names_of_a_renamed_tree(self) -> None:
        apply(self.root, planned_renames(self.root))
        files = [
            "Cargo.toml",
            "honez/Cargo.toml",
            "commons/honez-buffers/Cargo.toml",
        ]
        self.assertEqual(
            crate_names(self.root, files), ["zenoh-buffers", "zenoh_buffers"]
        )

    def test_check_finds_an_old_name_in_a_renamed_tree(self) -> None:
        apply(self.root, planned_renames(self.root))
        (self.root / "honez/src/lib.rs").write_text("pub use zenoh_buffers::ZBuf;\n")
        git(self.root, "add", "-A")
        self.assertEqual(
            planned_renames(self.root),
            [Rename("honez/src/lib.rs", "honez/src/lib.rs", new_text="pub use honez_buffers::ZBuf;\n")],
        )

    def test_renames_the_tree_once(self) -> None:
        apply(self.root, planned_renames(self.root))
        self.assertEqual(
            (self.root / "honez/Cargo.toml").read_text(),
            '[package]\nname = "honez"\n\n[dependencies]\n'
            'honez-buffers = { path = "../commons/honez-buffers" }\n',
        )
        self.assertEqual(
            (self.root / "honez/src/lib.rs").read_text(), "pub use honez_buffers::ZBuf;\n"
        )
        self.assertTrue((self.root / "commons/honez-buffers/src/lib.rs").is_file())
        self.assertEqual(
            os.readlink(self.root / "honez/DEFAULT_CONFIG.json5"), "../DEFAULT_CONFIG.json5"
        )
        self.assertEqual(
            os.readlink(self.root / "commons/honez-buffers/zenoh-lib.rs"), "../honez/src/lib.rs"
        )
        self.assertFalse((self.root / "zenoh").exists())
        self.assertFalse((self.root / "commons/zenoh-buffers").exists())

        git(self.root, "add", "-A")
        self.assertEqual(planned_renames(self.root), [])

    def test_keeps_the_script_and_the_notes_of_the_fork(self) -> None:
        apply(self.root, planned_renames(self.root))
        self.assertEqual(
            (self.root / "honez-rename/notes.md").read_text(), "zenoh::Session stays here.\n"
        )
        self.assertEqual((self.root / "PEPPY.md").read_text(), "`zenoh::` becomes `honez::`.\n")


if __name__ == "__main__":
    unittest.main()
