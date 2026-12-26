#!/usr/bin/env python3
"""Focused tests for the generated flat settings-page hierarchy."""

import importlib.util
import json
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent


def load_module():
    spec = importlib.util.spec_from_file_location(
        "autogenerate_docs", HERE / "autogenerate_docs.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def load_lychee_module():
    path = HERE.parent / "lychee_check.py"
    spec = importlib.util.spec_from_file_location("lychee_check", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def expect_exception(exception_type, message, callback):
    try:
        callback()
    except exception_type as error:
        assert message in str(error), str(error)
    else:
        raise AssertionError(
            f"expected {exception_type.__name__} containing {message!r}"
        )


def assert_index_aliases():
    with tempfile.TemporaryDirectory() as temp:
        docs = Path(temp)
        go_page = docs / "integrations/language-clients/go/index.mdx"
        trailing_page = docs / "development/index.mdx"
        go_page.parent.mkdir(parents=True)
        trailing_page.parent.mkdir(parents=True)
        go_page.write_text(
            "---\nslug: /integrations/go\n---\n"
            "\n## Connection details {#connection-details}\n",
            encoding="utf-8",
        )
        trailing_page.write_text(
            "---\nslug: /development/\n---\n"
            "\n## Development {#development}\n",
            encoding="utf-8",
        )
        lychee = load_lychee_module()
        lychee.dump_inputs = lambda docs_root: []
        mirror = docs / "lychee-mirror"
        lychee.build_tree(str(docs), str(mirror))
        assert (mirror / "integrations/language-clients/go.mdx").read_text(
            encoding="utf-8"
        ) == '<a id="connection-details"></a>\n'
        assert (mirror / "development.mdx").read_text(
            encoding="utf-8"
        ) == '<a id="development"></a>\n'
        assert not (mirror / "integrations/go.mdx").exists()


def assert_merge_tree_setting_aliases(mod):
    alias = "object_shared_data_serialization_version_for_zero_level_parts"
    canonical = "object_shared_data_serialization_version_for_small_parts"
    source = '''
DECLARE_WITH_ALIAS(MergeTreeObjectSharedDataSerializationVersion,
    object_shared_data_serialization_version_for_small_parts,
    "map_with_buckets", R"(
Serialization version for shared data in small parts.
)", 0, object_shared_data_serialization_version_for_zero_level_parts, \\
    {"26.12", "map", "map_with_buckets", "Renamed setting"})
'''
    content = (
        "## object_shared_data_serialization_version_for_small_parts "
        "{#object_shared_data_serialization_version_for_small_parts}\n\n"
        "Serialization version for shared data in small parts.\n"
    )
    content = mod.add_merge_tree_setting_aliases(content, source)
    _, _, sections = mod.parse_settings_page(content)
    assert sections[0].aliases == (alias,)

    repo_root = HERE.parents[4]
    actual_source = (
        repo_root / "src/Storages/MergeTree/MergeTreeSettings.cpp").read_text(
            encoding="utf-8")
    registered_aliases = mod.merge_tree_setting_aliases(actual_source)
    assert registered_aliases[canonical] == (alias,)
    assert registered_aliases["enable_block_number_column"] == (
        "allow_experimental_block_number_column",)
    assert len(registered_aliases) == actual_source.count("DECLARE_WITH_ALIAS(")
    generator = next(
        gen for gen in mod.SETTINGS_GENERATORS if gen["name"] == "mergetree-settings")
    assert generator["deps"]["MergeTreeSettings.cpp"] == \
        "src/Storages/MergeTree/MergeTreeSettings.cpp"

    family = mod.SETTINGS_SPLIT_FAMILIES["mergetree-settings"]
    routing = mod._settings_routing_from_disk(
        repo_root / "docs", repo_root, "mergetree-settings")
    pages = mod.group_session_settings(
        sections,
        base_route=family["base_route"],
        previous_routing=routing,
    )
    routes_script = mod._settings_legacy_routes_script(
        mod._settings_anchor_routes(pages),
        family,
        mod._settings_alias_routes(pages),
        mod._settings_alias_anchors(pages),
    )
    assert f'"{alias}":"{family["base_route"]}/object-shared"' in routes_script
    assert f'"{alias}":"{canonical}"' in routes_script
    explorer = mod._settings_explorer_component(pages, family)
    assert f'"{canonical}":["{alias}"]' in explorer


def generated_page(names, body_h1=None):
    sections = []
    for setting in names:
        name, anchor = setting if isinstance(setting, tuple) else (setting, setting)
        related = ""
        if name == "filesystem_cache_alpha":
            related = (
                "\nSee [force_aggregate](#force_aggregate_partitions_independently) "
                "and its [example](#force_aggregate_partitions_independently-example).\n\n"
                "### OpenSSL compatibility {#openssl}\n\n"
                "See [OpenSSL](#openSSL).\n\n"
                "### Parallel processing using `SAMPLE` key\n\n"
                "Details.\n\n"
                "### Resize Node: Inputs/Outputs\n\n"
                "More details.\n\n"
                "```text\n"
                "### Not a rendered heading\n"
                "```\n"
            )
        sections.append(
            f"## {name} {{#{anchor}}}\n\n"
            f'<SettingsInfoBlock type="Bool" default_value="0" />\n\n'
            '<VersionHistory rows={[{"id": "row-1","items": '
            '[{"label": "25.1"},{"label": "1"},{"label": "Enabled by default"}]}, '
            '{"id": "row-2","items": [{"label": "24.8"},{"label": "0"},'
            '{"label": "New setting"}]}]}/>\n\n'
            f"Description for {name}.{related}\n")
    heading = f"# {body_h1}\n\n" if body_h1 else ""
    return (
        "---\n"
        "title: 'Session Settings'\n"
        "sidebarTitle: 'Session Settings'\n"
        "description: 'Settings.'\n"
        "---\n\n"
        'import SettingsInfoBlock from "/snippets/components/SettingsInfoBlock/SettingsInfoBlock.jsx";\n\n'
        'import VersionHistory from "/snippets/components/VersionHistory/VersionHistory.jsx";\n\n'
        + heading
        + "{/* Autogenerated */}\n"
        "Generated introduction.\n\n"
        + "".join(sections)
    )


def marker_generated_page(names):
    page = generated_page(names)
    first_heading = f"## {names[0]} {{#{names[0]}}}"
    return (
        page.replace(
            first_heading,
            "{/*AUTOGENERATED_START*/}\n" + first_heading,
            1,
        ).rstrip()
        + "\n{/*AUTOGENERATED_END*/}\n"
    )


def setting_names(mod, content):
    return {match.group("name") for match in mod.SESSION_SETTINGS_HEADING_RE.finditer(content)}


def assert_handwritten_settings_content(mod):
    for family_name in mod.SETTINGS_SPLIT_FAMILIES:
        with tempfile.TemporaryDirectory() as temp:
            docs = Path(temp)
            base = mod.SETTINGS_SPLIT_FAMILIES[family_name]["base_route"].lstrip("/")
            dest = docs / (base + ".mdx")
            shard = docs / base / "vector-search.mdx"
            source = generated_page(["vector_search_a", "vector_search_b"])

            def regenerate():
                artifacts = mod.split_settings_page(dest, source, docs, family_name)
                return next(item.content for item in artifacts if item.path == shard)

            generated = regenerate()
            shard.parent.mkdir(parents=True)
            shard.write_text(generated, encoding="utf-8")
            assert regenerate() == generated

            prefix = (
                "---\ntitle: Custom title\n---\n\n"
                'import SettingsInfoBlock from "/snippets/components/SettingsInfoBlock/SettingsInfoBlock.jsx";\n\n'
                "Operator notes.\n\n" + mod.AUTOGENERATED_START
            )
            suffix = mod.AUTOGENERATED_END + "\n\n## Examples {#examples}\n\nTry these.\n"
            shard.write_text(prefix + "\n\nOld settings.\n\n" + suffix, encoding="utf-8")
            updated = regenerate()
            assert updated.startswith(prefix)
            assert updated.endswith(suffix)
            assert updated.count("import SettingsInfoBlock from ") == 1
            assert "Old settings." not in updated
            body = updated[len(prefix):-len(suffix)]
            assert setting_names(mod, body) == {"vector_search_a", "vector_search_b"}
            shard.write_text(updated, encoding="utf-8")
            assert regenerate() == updated

            # A local alias does not bind the name used in the generated settings.
            module = '"/snippets/components/VersionHistory/VersionHistory.jsx"'
            named_import = f"import {{ VersionHistory }} from {module};"
            alias = f"import {{ VersionHistory as CustomHistory }} from {module};"
            multiline = f"import {{\n    VersionHistory,\n}} from {module};"
            for statement, needs_import in ((alias, True), (multiline, False)):
                page = updated.replace(named_import, "").replace(
                    "Operator notes.", statement)
                shard.write_text(page, encoding="utf-8")
                result = regenerate()
                assert statement in result
                assert (named_import in result) == needs_import

            # Only the handwritten example still uses the component.
            source = "\n".join(
                line for line in source.splitlines() if not line.startswith("<VersionHistory ")
            )
            page = updated.replace("Try these.", "<VersionHistory rows={[]} />")
            shard.write_text(page, encoding="utf-8")
            assert named_import in regenerate()

            shard.write_text(prefix, encoding="utf-8")
            expect_exception(ValueError, "missing the AUTOGENERATED markers", regenerate)


def main():
    mod = load_module()
    mod.SESSION_SETTINGS_PREFIX_GROUP_MIN = 2
    assert_index_aliases()
    assert_handwritten_settings_content(mod)
    assert_merge_tree_setting_aliases(mod)

    repo_root = HERE.parents[4]
    redirects = json.loads((repo_root / "docs/_site/redirects.json").read_text(
        encoding="utf-8"
    ))
    redirects_by_source = {
        redirect["source"]: redirect["destination"]
        for redirect in redirects
    }
    assert redirects_by_source["/integrations/go"] == \
        "/integrations/language-clients/go/index"
    assert "/integrations/language-clients/go/index" not in redirects_by_source

    for family_name in mod.SETTINGS_SPLIT_FAMILIES:
        routing = mod._settings_routing_from_disk(
            repo_root / "docs", repo_root, family_name
        )
        assert routing["routes"]
        assert routing["anchorRoutes"]

    generator_order = [
        generator["name"] for generator in mod.SETTINGS_GENERATORS
    ]
    assert generator_order.index("beta-and-experimental") > max(
        generator_order.index(family_name)
        for family_name in mod.SETTINGS_SPLIT_FAMILIES
    )
    selected_generator_names = [
        generator["name"]
        for generator in mod.select_generators(
            mod.SETTINGS_GENERATORS, "session-settings")
    ]
    assert selected_generator_names == [
        "session-settings",
        "beta-and-experimental",
    ]

    for badge in ("ExperimentalBadge", "BetaBadge", "CloudOnlyBadge"):
        import_line = (
            f'import {badge} from '
            f'"/snippets/components/{badge}/{badge}.jsx";'
        )
        assert mod._component_imports_for_page(
            import_line, f"<{badge}/>"
        ) == [
            f'import {{ {badge} }} from '
            f'"/snippets/components/{badge}/{badge}.jsx";'
        ]

    version_history_import = (
        'import VersionHistory from '
        '"/snippets/components/VersionHistory/VersionHistory.jsx";'
    )
    named_version_history_import = (
        'import { VersionHistory } from '
        '"/snippets/components/VersionHistory/VersionHistory.jsx";'
    )
    assert mod._component_imports_for_page(
        version_history_import,
        "<VersionHistory rows={[]} />",
    ) == [named_version_history_import]
    assert mod._component_imports_for_page(
        named_version_history_import,
        "<VersionHistory rows={[]} />",
    ) == [named_version_history_import]

    names = [
        "filesystem_cache_alpha", "filesystem_cache_beta",
        "filesystem_prefetch_alpha", "filesystem_prefetch_beta",
        "filesystem_unmatched",
        "force_aggregate_partitions_independently",
        "force_aggregation_in_order",
        "force_data_skipping_indices",
        "force_optimize_projection", "force_optimize_skip_unused_shards",
        "page_cache_alpha", "page_cache_beta",
        "standalone",
    ]

    complex_page = generated_page([
        "ordinary_setting",
        "config-file",
        "distributed_ddl.max_tasks_in_queue",
        ("openSSL.client.caConfig", "openssl.client.caconfig"),
    ])
    _, _, complex_sections = mod.parse_settings_page(complex_page)
    assert [
        (section.name, section.anchor)
        for section in complex_sections
    ] == [
        ("ordinary_setting", "ordinary_setting"),
        ("config-file", "config-file"),
        (
            "distributed_ddl.max_tasks_in_queue",
            "distributed_ddl.max_tasks_in_queue",
        ),
        ("openSSL.client.caConfig", "openssl.client.caconfig"),
    ]

    aliases_page = generated_page(["canonical_setting"])
    aliases_page = aliases_page.replace(
        "Description for canonical_setting.",
        "**Aliases**: `legacy_setting`, `older_setting`\n\n"
        "Description for canonical_setting.",
    )
    _, _, aliases_sections = mod.parse_settings_page(aliases_page)
    assert aliases_sections[0].aliases == ("legacy_setting", "older_setting")
    aliases_pages = mod.group_session_settings(
        aliases_sections,
        base_route=mod.SESSION_SETTINGS_BASE_ROUTE,
    )
    aliases_route_script = mod._settings_legacy_routes_script(
        mod._settings_anchor_routes(aliases_pages),
        mod.SETTINGS_SPLIT_FAMILIES["session-settings"],
        mod._settings_alias_routes(aliases_pages),
        mod._settings_alias_anchors(aliases_pages),
    )
    aliases_routes = mod._parse_settings_legacy_routes_script(
        aliases_route_script,
        "session-settings",
    )
    assert aliases_routes["legacy_setting"] == \
        "/reference/settings/session-settings/other"
    assert '"legacy_setting":"canonical_setting"' in aliases_route_script
    aliases_explorer = mod._settings_explorer_component(aliases_pages)
    assert '"canonical_setting":["legacy_setting","older_setting"]' in aliases_explorer
    assert "...(settingAliases[setting.name] || [])" in aliases_explorer
    server_family = mod.SETTINGS_SPLIT_FAMILIES["server-settings"]
    complex_pages = mod.group_session_settings(
        complex_sections,
        base_route=server_family["base_route"],
    )
    complex_anchor_routes = mod._settings_anchor_routes(
        complex_pages, source_sections=complex_sections
    )
    complex_explorer = mod._settings_explorer_component(
        complex_pages, server_family
    )
    assert "settingAliases" not in complex_explorer
    assert "matchesSearch(setting.name)" in complex_explorer
    assert (
        '"name":"openSSL.client.caConfig",'
        '"path":"/other'
        '#openssl.client.caconfig","default":"0"'
    ) in complex_explorer
    assert complex_anchor_routes["openssl.client.caconfig"] == \
        "/reference/settings/server-settings/settings/other"

    with tempfile.TemporaryDirectory() as temp:
        repo = Path(temp)
        docs = repo / "docs"
        for family_name, family in mod.SETTINGS_SPLIT_FAMILIES.items():
            anchor = (
                "unique_key_max_encoded_size"
                if family["base_route"] == mod.SESSION_SETTINGS_BASE_ROUTE
                else "unrelated_setting"
            )
            target = family["base_route"] + (
                "/unique-key"
                if anchor == "unique_key_max_encoded_size"
                else "/other"
            )
            routes_path = mod._settings_legacy_routes_path(docs, family_name)
            routes_path.parent.mkdir(parents=True, exist_ok=True)
            routes_path.write_text(
                mod._settings_legacy_routes_script(
                    {anchor: target}, family
                ),
                encoding="utf-8",
            )
            contract_path = mod._settings_route_contract_path(
                repo, family_name
            )
            contract_path.parent.mkdir(parents=True, exist_ok=True)
            contract_path.write_text(mod._settings_route_contract([{
                "prefix": anchor.rsplit("_", 1)[0],
                "mode": "raw",
                "target": target,
            }]), encoding="utf-8")

        stale_link = (
            "[unique_key_max_encoded_size]"
            "(/reference/settings/session-settings/other"
            "#unique_key_max_encoded_size)"
        )
        assert mod._rewrite_setting_links_from_routes(
            stale_link, docs, repo_root=repo
        ) == (
            "[unique_key_max_encoded_size]"
            "(/reference/settings/session-settings/unique-key"
            "#unique_key_max_encoded_size)"
        )

    with tempfile.TemporaryDirectory() as temp:
        repo = Path(temp)
        docs = repo / "docs"
        family_name = "session-settings"
        family = mod.SETTINGS_SPLIT_FAMILIES[family_name]
        base_route = family["base_route"]
        dest = docs / "reference/settings/session-settings.mdx"
        legacy_routes_path = mod._settings_legacy_routes_path(
            docs, family_name
        )
        route_contract_path = mod._settings_route_contract_path(
            repo, family_name
        )
        legacy_routes_path.parent.mkdir(parents=True)
        route_contract_path.parent.mkdir(parents=True)

        valid_routes = [
            {
                "prefix": "stable",
                "mode": "token",
                "target": base_route + "/stable",
            },
            {
                "prefix": "",
                "mode": "raw",
                "target": base_route + "/other",
            },
        ]
        valid_anchor_routes = {
            "stable_alpha": base_route + "/stable",
            "misc_setting": base_route + "/other",
        }
        valid_legacy_script = mod._settings_legacy_routes_script(
            valid_anchor_routes, family
        )
        route_contract_path.write_text(
            mod._settings_route_contract(valid_routes), encoding="utf-8"
        )

        expect_exception(
            FileNotFoundError,
            "refusing to regenerate settings pages without stable routing",
            lambda: mod.split_session_settings_page(
                dest,
                generated_page(["stable_alpha"]),
                docs,
                route_contract_path,
            ),
        )
        legacy_routes_path.write_text(
            valid_legacy_script, encoding="utf-8"
        )
        route_contract_path.unlink()
        expect_exception(
            FileNotFoundError,
            "refusing to regenerate settings pages without stable routing",
            lambda: mod.split_session_settings_page(
                dest,
                generated_page(["stable_alpha"]),
                docs,
                route_contract_path,
            ),
        )

        def expect_invalid_routing(routes, anchor_routes, message):
            route_contract_path.write_text(
                mod._settings_route_contract(routes), encoding="utf-8"
            )
            legacy_routes_path.write_text(
                mod._settings_legacy_routes_script(anchor_routes, family),
                encoding="utf-8",
            )
            expect_exception(
                ValueError,
                message,
                lambda: mod._settings_routing_from_disk(
                    docs, repo, family_name
                ),
            )

        invalid_route = dict(valid_routes[0])
        invalid_route["prefix"] = "stable prefix"
        expect_invalid_routing(
            [invalid_route, valid_routes[1]],
            valid_anchor_routes,
            "route prefix",
        )

        invalid_route = dict(valid_routes[0])
        invalid_route["mode"] = "glob"
        expect_invalid_routing(
            [invalid_route, valid_routes[1]],
            valid_anchor_routes,
            "route mode",
        )

        wrong_precedence_routes = [
            {
                "prefix": "use",
                "mode": "token",
                "target": base_route + "/use",
            },
            {
                "prefix": "use_page",
                "mode": "token",
                "target": base_route + "/use-page",
            },
            valid_routes[1],
        ]
        expect_invalid_routing(
            wrong_precedence_routes,
            {"use_page_cache_for_local_disks": base_route + "/use-page"},
            "route order",
        )

        invalid_route = dict(valid_routes[0])
        invalid_route["target"] = "/reference/settings/formats/stable"
        expect_invalid_routing(
            [invalid_route, valid_routes[1]],
            valid_anchor_routes,
            "is outside",
        )

        invalid_route = dict(valid_routes[0])
        invalid_route["target"] = base_route + "/stable/nested"
        expect_invalid_routing(
            [invalid_route, valid_routes[1]],
            valid_anchor_routes,
            "must identify one flat shard",
        )

        duplicate_prefix = dict(valid_routes[1])
        duplicate_prefix["prefix"] = "stable"
        expect_invalid_routing(
            [valid_routes[0], duplicate_prefix],
            valid_anchor_routes,
            "duplicate session-settings settings route prefix",
        )

        duplicate_target = {
            "prefix": "stable_more",
            "mode": "token",
            "target": base_route + "/stable",
        }
        expect_invalid_routing(
            [valid_routes[0], duplicate_target, valid_routes[1]],
            valid_anchor_routes,
            "duplicate session-settings settings route target",
        )

        expect_invalid_routing(
            valid_routes,
            {"stable_alpha": base_route + "/missing"},
            "is not present in the route contract",
        )

        orphan_route = {
            "prefix": "retired",
            "mode": "token",
            "target": base_route + "/retired",
        }
        expect_invalid_routing(
            [orphan_route, *valid_routes],
            valid_anchor_routes,
            "route targets without anchors",
        )

        expect_invalid_routing(
            valid_routes,
            {},
            "the registry must not be empty",
        )

    with tempfile.TemporaryDirectory() as temp:
        docs = Path(temp)
        dest = docs / "reference/settings/session-settings.mdx"

        artifacts = mod.split_session_settings_page(dest, generated_page(names), docs)
        by_path = {artifact.path: artifact.content for artifact in artifacts}

        expected_paths = {
            dest,
            docs / "snippets/components/SessionSettingsExplorer/SessionSettingsExplorer.jsx",
            docs / "_site/customizations/settings-legacy-routes/session-settings.js",
            docs / "reference/settings/session-settings/filesystem-cache.mdx",
            docs / "reference/settings/session-settings/filesystem-prefetch.mdx",
            docs / "reference/settings/session-settings/force.mdx",
            docs / "reference/settings/session-settings/force-optimize.mdx",
            docs / "reference/settings/session-settings/page-cache.mdx",
            docs / "reference/settings/session-settings/other.mdx",
            docs / "reference/settings/session-settings/navigation.json",
        }
        assert expected_paths <= set(by_path), set(by_path)
        assert mod.reconcile_generated_artifacts(
            artifacts, [], docs, write=True
        ) == 0
        assert not (
            docs / "reference/settings/session-settings/manifest.json"
        ).exists()
        lychee = load_lychee_module()
        routes_path = mod._settings_legacy_routes_path(
            docs, "session-settings"
        )
        expected_anchors = set(mod._parse_settings_legacy_routes_script(
            routes_path.read_text(encoding="utf-8"), "session-settings"
        ))
        assert lychee.collect_generated_setting_anchors(dest) == \
            expected_anchors

        lychee.dump_inputs = lambda docs_root: [
            "reference/settings/session-settings.mdx"
        ]
        mirror = docs / "lychee-mirror"
        lychee.build_tree(str(docs), str(mirror))
        mirrored_overview = (
            mirror / "reference/settings/session-settings.mdx"
        ).read_text(encoding="utf-8")
        assert all(
            f'<a id="{anchor}"></a>' in mirrored_overview
            for anchor in expected_anchors
        )

        routes_script_on_disk = routes_path.read_text(encoding="utf-8")
        routes_path.write_text("malformed", encoding="utf-8")
        assert not lychee.collect_generated_setting_anchors(dest)
        route_line = next(
            line for line in routes_script_on_disk.splitlines()
            if line.startswith("window.clickhouseSettingsLegacyRoutes[")
        )
        assignment = route_line[:route_line.index(" = ") + 3]
        routes_path.write_text(
            assignment + "[];\n",
            encoding="utf-8",
        )
        assert not lychee.collect_generated_setting_anchors(dest)
        routes_path.unlink()
        assert not lychee.collect_generated_setting_anchors(dest)
        routes_path.write_text(routes_script_on_disk, encoding="utf-8")

        generated_names = set()
        for path, content in by_path.items():
            if path.suffix == ".mdx" and path != dest:
                assert content.count(mod.AUTOGENERATED_START) == 1
                assert content.count(mod.AUTOGENERATED_END) == 1
                assert mod.is_fully_autogenerated_page(content)
                generated_names.update(setting_names(mod, content))
        assert generated_names == set(names), (generated_names, names)
        cache_page = by_path[
            docs / "reference/settings/session-settings/filesystem-cache.mdx"]
        assert "](/reference/settings/session-settings/force#force_aggregate_partitions_independently)" in cache_page
        assert "](/reference/settings/session-settings/force#force_aggregate_partitions_independently-example)" in cache_page
        assert "## force_data_skipping_indices" in by_path[
            docs / "reference/settings/session-settings/force.mdx"]
        assert "## force_optimize_projection" in by_path[
            docs / "reference/settings/session-settings/force-optimize.mdx"]
        page_cache = by_path[
            docs / "reference/settings/session-settings/page-cache.mdx"]
        assert "title: 'page_cache_* session settings'" in page_cache
        assert "## page_cache_alpha" in page_cache
        assert docs / "reference/settings/session-settings/page.mdx" not in by_path
        assert docs / "reference/settings/session-settings/retired.mdx" not in by_path
        assert "## standalone" in by_path[
            docs / "reference/settings/session-settings/other.mdx"]
        assert "## filesystem_unmatched" in by_path[
            docs / "reference/settings/session-settings/other.mdx"]
        assert "## filesystem_unmatched" not in by_path[
            docs / "reference/settings/session-settings/filesystem-cache.mdx"]
        for name in names:
            assert f'<a id="{name}" href="' not in by_path[dest]
        assert "SessionSettingsRedirect" not in by_path[dest]
        assert "SessionSettingsExplorer" in by_path[dest]
        routes_script = by_path[
            docs / "_site/customizations/settings-legacy-routes/session-settings.js"]
        assert (
            '"filesystem_cache_alpha":'
            '"/reference/settings/session-settings/filesystem-cache"'
        ) in routes_script
        explorer = by_path[
            docs / "snippets/components/SessionSettingsExplorer/SessionSettingsExplorer.jsx"]
        assert '"label":"filesystem_*"' not in explorer
        assert '"label":"filesystem_cache_*"' in explorer
        assert '"label":"filesystem_prefetch_*"' in explorer
        assert '"label":"force_optimize_*"' in explorer
        assert '"label":"page_cache_*"' in explorer
        assert '"label":"page_*"' not in explorer
        assert 'aria-expanded={isOpen}' in explorer
        assert "const [allGroupKeys] = useState" in explorer
        assert "return shouldCollapse ? new Set() : new Set(allGroupKeys);" in explorer
        assert 'aria-pressed={allGroupsExpanded}' in explorer
        assert 'aria-label={allGroupsExpanded ? "Collapse all" : "Expand all"}' in explorer
        assert '<span>{allGroupsExpanded ? "Collapse all" : "Expand all"}</span>' in explorer
        assert '<path d="m6 9 6 6 6-6" />' in explorer
        assert '<path d="m9 18 6-6-6-6" />' in explorer
        assert 'className="flex min-w-full items-center justify-between gap-4"' in explorer
        assert 'className="relative w-full"' in explorer
        assert "border-gray-500 bg-gray-50" in explorer
        assert "placeholder:text-gray-600" in explorer
        assert "focus:border-gray-600" in explorer
        assert "dark:border-white/30 dark:bg-white/5" in explorer
        assert "dark:placeholder:text-gray-400" in explorer
        assert "dark:focus:border-[#fdff75]" in explorer
        assert "focus:ring-" not in explorer
        assert '<circle cx="11" cy="11" r="8" />' in explorer
        assert '<path d="m21 21-4.3-4.3" />' in explorer
        assert 'style={{ top: "50%", transform: "translateY(-50%)" }}' in explorer
        assert "py-2 pl-9 pr-3" in explorer
        assert '<details' not in explorer
        assert '<summary' not in explorer
        assert explorer.startswith(
            "const SessionSettingsExplorer = ({ href: baseRoute }) => {"
        )
        component_start = explorer.index(
            "const SessionSettingsExplorer = ({ href: baseRoute }) => {"
        )
        assert component_start == 0
        assert explorer.index(
            "  const [entries] = useState(() => ("
        ) > component_start
        assert "const entries = " not in explorer
        assert "const anchorRoutes = " not in explorer
        assert "<ExplorerGroup" not in explorer
        assert "<Branch" not in explorer
        assert "window.location" not in explorer
        assert "resolveLegacyRedirect" not in explorer
        assert (
            '"openssl":'
            '"/reference/settings/session-settings/filesystem-cache"'
        ) in routes_script
        assert (
            '"path":"/filesystem-cache#filesystem_cache_alpha"'
            in explorer)
        assert '"default":"0"' in explorer
        assert 'title="Default value"' in explorer
        assert "(default: {item.value.default})" in explorer
        assert "text-gray-500 dark:text-gray-400" in explorer
        assert 'gridTemplateColumns: "44ch max-content"' in explorer
        assert 'style={{ overflowWrap: "anywhere" }}' in explorer
        assert (
            'href={`https://clickhouse.com/docs${baseRoute}${item.value.path}`}'
            in explorer
        )
        assert 'item.value.name.split("_")' in explorer
        assert "<wbr />" in explorer
        assert "settingNameColumnWidth" not in explorer
        assert '<span aria-hidden="true"> · </span>' not in explorer
        assert "item.value.default !== undefined" in explorer
        assert "## All session settings" not in by_path[dest]
        assert "### A" not in by_path[dest]
        navigation = json.loads(by_path[
            docs / "reference/settings/session-settings/navigation.json"])
        assert navigation["root"] == "reference/settings/session-settings"
        assert navigation["directory"] == "none"
        assert navigation["pages"][:5] == [
            "reference/settings/session-settings/filesystem-cache",
            "reference/settings/session-settings/filesystem-prefetch",
            "reference/settings/session-settings/force",
            "reference/settings/session-settings/force-optimize",
            "reference/settings/session-settings/page-cache",
        ]
        assert all(isinstance(page, str) for page in navigation["pages"])

        generated_anchor_routes = mod._parse_settings_legacy_routes_script(
            routes_script, "session-settings"
        )
        assert generated_anchor_routes["filesystem_cache_alpha"] == \
            "/reference/settings/session-settings/filesystem-cache"
        assert generated_anchor_routes["openssl"] == \
            "/reference/settings/session-settings/filesystem-cache"
        assert generated_anchor_routes[
            "parallel-processing-using-sample-key"
        ] == "/reference/settings/session-settings/filesystem-cache"
        assert generated_anchor_routes[
            "resize-node-inputs/outputs"
        ] == "/reference/settings/session-settings/filesystem-cache"
        assert "not-a-rendered-heading" not in generated_anchor_routes
        assert generated_anchor_routes["page_cache_alpha"] == \
            "/reference/settings/session-settings/page-cache"
        assert "](/reference/settings/session-settings/filesystem-cache#openssl)" in cache_page
        assert generated_anchor_routes["filesystem_unmatched"] == \
            "/reference/settings/session-settings/other"
        assert "sidebarTitle: 'filesystem_cache_*'" in cache_page
        assert "title: 'filesystem_cache_* session settings'" in cache_page

        empty_default_page = mod.SettingPage(
            base_route=mod.SESSION_SETTINGS_BASE_ROUTE,
            parts=("empty",),
            label="empty_*",
            match_prefix="empty",
            match_mode="token",
            sections=[mod.SettingSection(
                "empty_default",
                "empty_default",
                "## empty_default {#empty_default}\n",
            )],
        )
        empty_default_explorer = mod._settings_explorer_component(
            [empty_default_page]
        )
        assert (
            '"name":"empty_default",'
            '"path":"/empty#empty_default",'
            '"default":"\\"\\""'
        ) in empty_default_explorer
        server_empty_default_explorer = mod._settings_explorer_component(
            [empty_default_page],
            mod.SETTINGS_SPLIT_FAMILIES["server-settings"],
        )
        assert '"default":"\\"\\""' not in server_empty_default_explorer

        server_page_with_empty_default = generated_page(
            ["server_empty_default"]
        ).replace('default_value="0"', 'default_value=""')
        _, _, server_sections = mod.parse_settings_page(
            server_page_with_empty_default
        )
        assert server_sections[0].default_value == '""'
        server_pages = mod.group_session_settings(
            server_sections,
            base_route=server_family["base_route"],
        )
        server_explorer = mod._settings_explorer_component(
            server_pages, server_family
        )
        assert (
            '"name":"server_empty_default",'
            '"path":"/other'
            '#server_empty_default","default":"\\"\\""'
        ) in server_explorer
        server_sql = (
            HERE / "sql" / "global-server-settings.sql"
        ).read_text(encoding="utf-8")
        assert "if(type != ''," in server_sql
        assert "if(type != '' AND default != ''," not in server_sql

        manual_server_source = (
            HERE.parents[4]
            / "docs/reference/settings/server-settings"
            / "_server_settings_outside_source.mdx"
        ).read_text(encoding="utf-8")
        _, _, manual_server_sections = mod.parse_settings_page(
            manual_server_source
        )
        manual_server_sections_by_name = {
            section.name: section for section in manual_server_sections
        }
        table_engines_section = manual_server_sections_by_name[
            "table_engines_require_grant"
        ]
        assert "<CloudNotSupportedBadge/>" in table_engines_section.markdown
        assert mod._component_imports_for_page(
            "",
            table_engines_section.markdown,
            server_family["detail_component_imports"],
        ) == [
            'import { CloudNotSupportedBadge } from '
            '"/snippets/components/CloudNotSupportedBadge/CloudNotSupportedBadge.jsx";'
        ]
        expected_manual_server_defaults = {
            "allow_implicit_no_password": "true",
            "allow_no_password": "true",
            "allow_plaintext_password": "true",
            "auth_use_forwarded_address": "false",
            "bcrypt_workfactor": "12",
            "default_password_type": "sha256_password",
            "default_profile": "default",
            "default_session_timeout": "60",
            "disable_tunneling_for_https_requests_over_http_proxy": "false",
            "http_server_default_response": '"Ok.\\n"',
            "interserver_listen_host": "listen_host",
            "replica_group_name": '""',
            "table_engines_require_grant": "false",
            "tcp_port_secure": "9440",
            "workload_path": "<path>/workload/",
        }
        for name, default_value in expected_manual_server_defaults.items():
            assert (
                manual_server_sections_by_name[name].default_value
                == default_value
            )
        manual_server_page = mod.SettingPage(
            base_route=server_family["base_route"],
            parts=("other",),
            label="Other",
            match_prefix="",
            match_mode="token",
            sections=[
                manual_server_sections_by_name[name]
                for name in expected_manual_server_defaults
            ],
        )
        manual_server_explorer = mod._settings_explorer_component(
            [manual_server_page], server_family
        )
        for name, default_value in expected_manual_server_defaults.items():
            expected_setting = {
                "name": name,
                "path": f"/other#{name}",
                "default": default_value,
            }
            assert json.dumps(
                expected_setting, separators=(",", ":")
            ) in manual_server_explorer

        regrouped = mod.group_session_settings([
            mod.SettingSection(
                "timeout_before_checking_execution_speed",
                "timeout_before_checking_execution_speed",
                "parent setting",
            ),
            mod.SettingSection(
                "timeout_overflow_mode",
                "timeout_overflow_mode",
                "child setting one",
            ),
            mod.SettingSection(
                "timeout_overflow_mode_only",
                "timeout_overflow_mode_only",
                "child setting two",
            ),
        ])
        timeout_page = next(
            page for page in regrouped
            if page.label == "timeout_overflow_mode_*"
        )
        assert [section.name for section in timeout_page.sections] == [
            "timeout_overflow_mode",
            "timeout_overflow_mode_only",
        ]
        assert not timeout_page.children
        timeout_other = next(page for page in regrouped if page.label == "Other")
        assert [section.name for section in timeout_other.sections] == [
            "timeout_before_checking_execution_speed"
        ]

        representative_pages = mod.group_session_settings([
            mod.SettingSection(
                name,
                name,
                name,
            )
            for name in [
                "short_circuit_function_evaluation",
                "short_circuit_function_evaluation_for_nulls",
                "short_circuit_function_evaluation_for_nulls_threshold",
                "stream_flush_interval_ms",
                "stream_like_engine_allow_direct_select",
                "stream_like_engine_insert_queue",
                "stream_poll_timeout_ms",
            ]
        ])
        assert [page.label for page in representative_pages] == [
            "short_circuit_function_evaluation_*",
            "stream_*",
            "stream_like_*",
        ]
        assert [page.route for page in representative_pages] == [
            "/reference/settings/session-settings/short-circuit-function-evaluation",
            "/reference/settings/session-settings/stream",
            "/reference/settings/session-settings/stream-like",
        ]
        assert all(not page.children for page in representative_pages)

        stable_manifest = {
            "anchorRoutes": {
                "select_sequential_consistency": (
                    "/reference/settings/session-settings/other"
                ),
                "sort_overflow_mode": (
                    "/reference/settings/session-settings/other"
                ),
                "stable_alpha": (
                    "/reference/settings/session-settings/stable"
                ),
                "stable_beta": (
                    "/reference/settings/session-settings/stable"
                ),
            },
            "routes": [
                {
                    "prefix": "stable",
                    "mode": "token",
                    "target": "/reference/settings/session-settings/stable",
                },
                {
                    "prefix": "",
                    "mode": "raw",
                    "target": "/reference/settings/session-settings/other",
                },
            ],
        }
        stable_pages = mod.group_session_settings([
            mod.SettingSection(name, name, name)
            for name in [
                "select",
                "select_sequential_consistency",
                "sort",
                "sort_overflow_mode",
                "stable_alpha",
                "stable_beta",
                "stable_gamma",
                "brand_new_alpha",
                "brand_new_beta",
            ]
        ], previous_routing=stable_manifest)
        stable_pages_by_route = {
            page.route: page for page in stable_pages
        }
        assert "/reference/settings/session-settings/select" not in \
            stable_pages_by_route
        assert "/reference/settings/session-settings/sort" not in \
            stable_pages_by_route
        assert [
            section.name for section in stable_pages_by_route[
                "/reference/settings/session-settings/other"
            ].sections
        ] == [
            "select",
            "select_sequential_consistency",
            "sort",
            "sort_overflow_mode",
        ]
        assert [
            section.name for section in stable_pages_by_route[
                "/reference/settings/session-settings/stable"
            ].sections
        ] == ["stable_alpha", "stable_beta", "stable_gamma"]
        assert [
            section.name for section in stable_pages_by_route[
                "/reference/settings/session-settings/brand-new"
            ].sections
        ] == ["brand_new_alpha", "brand_new_beta"]
        shrunk_pages = mod.group_session_settings([
            mod.SettingSection(
                "stable_alpha", "stable_alpha", "stable_alpha")
        ], previous_routing=stable_manifest)
        assert len(shrunk_pages) == 1
        assert shrunk_pages[0].route == \
            "/reference/settings/session-settings/stable"

        with tempfile.TemporaryDirectory() as stable_temp:
            stable_docs = Path(stable_temp)
            stable_dest = (
                stable_docs / "reference/settings/session-settings.mdx"
            )
            stable_routes_path = mod._settings_legacy_routes_path(
                stable_docs, "session-settings"
            )
            stable_routes_path.parent.mkdir(parents=True)
            stable_routes_path.write_text(
                mod._settings_legacy_routes_script(
                    stable_manifest["anchorRoutes"],
                    mod.SETTINGS_SPLIT_FAMILIES["session-settings"],
                ),
                encoding="utf-8",
            )
            stable_contract_path = mod._settings_route_contract_path(
                stable_docs, "session-settings"
            )
            stable_contract_path.parent.mkdir(parents=True)
            stable_contract_path.write_text(
                mod._settings_route_contract(stable_manifest["routes"]),
                encoding="utf-8",
            )
            stable_artifacts = mod.split_session_settings_page(
                stable_dest,
                generated_page([
                    "select",
                    "select_sequential_consistency",
                    "sort",
                    "sort_overflow_mode",
                ]),
                stable_docs,
                stable_contract_path,
            )
            stable_artifacts_by_path = {
                artifact.path: artifact.content
                for artifact in stable_artifacts
            }
            assert (
                stable_docs / "reference/settings/session-settings/select.mdx"
            ) not in stable_artifacts_by_path
            assert (
                stable_docs / "reference/settings/session-settings/sort.mdx"
            ) not in stable_artifacts_by_path
            stable_other = stable_artifacts_by_path[
                stable_docs / "reference/settings/session-settings/other.mdx"
            ]
            assert "## select {#select}" in stable_other
            assert (
                "## select_sequential_consistency "
                "{#select_sequential_consistency}"
            ) in stable_other
            assert "## sort {#sort}" in stable_other
            assert "## sort_overflow_mode {#sort_overflow_mode}" in stable_other

        large_prefix_pages = mod.group_session_settings([
            mod.SettingSection(
                f"large_group_{index}",
                f"large_group_{index}",
                "x" * 1000,
            )
            for index in range(151)
        ])
        assert [
            (page.label, len(page.sections))
            for page in large_prefix_pages
        ] == [("large_group_*", 151)]

        shard_dir = dest.with_suffix("")
        assert all(
            len(path.relative_to(shard_dir).parts) == 1
            for path in by_path
            if path.suffix == ".mdx" and path != dest
        )

    with tempfile.TemporaryDirectory() as temp:
        docs = Path(temp)
        dest = docs / "reference/settings/session-settings.mdx"
        first_artifacts = mod.split_session_settings_page(
            dest, generated_page(["foo_alpha", "foo_beta"]), docs)
        assert mod.reconcile_generated_artifacts(
            first_artifacts, [], docs, write=True) == 0
        obsolete_page = docs / "reference/settings/session-settings/foo.mdx"
        assert obsolete_page.is_file()
        handwritten_page = (
            docs / "reference/settings/session-settings/handwritten.mdx"
        )
        handwritten_page.write_text(
            "---\ntitle: Handwritten\n---\n\nThis page is not generated.\n",
            encoding="utf-8",
        )

        second_artifacts = mod.split_session_settings_page(
            dest, generated_page(["qux_alpha", "qux_beta"]), docs)
        # Simulate the old write behavior: update the current artifacts without
        # reconciling pages emitted by the previous grouping.
        assert mod.reconcile_generated_artifacts(
            second_artifacts, [], docs, write=True) == 0
        assert obsolete_page.is_file()

        stale_paths = mod.stale_settings_page_paths(
            "session-settings", second_artifacts, docs)
        assert stale_paths == [obsolete_page.resolve()]
        assert mod.reconcile_generated_artifacts(
            second_artifacts, stale_paths, docs, check=True) == 1
        assert obsolete_page.is_file()

        assert mod.reconcile_generated_artifacts(
            second_artifacts, stale_paths, docs, write=True) == 0
        assert not obsolete_page.exists()
        assert handwritten_page.is_file()
        assert (
            docs / "reference/settings/session-settings/qux.mdx"
        ).is_file()
        assert not mod.stale_settings_page_paths(
            "session-settings", second_artifacts, docs)
        assert mod.reconcile_generated_artifacts(
            second_artifacts, [], docs, check=True) == 0

    family_names = [
        "filesystem_cache_alpha", "filesystem_cache_beta",
        "filesystem_prefetch_alpha", "filesystem_prefetch_beta",
        "filesystem_unmatched", "standalone",
    ]
    for family_name in ("server-settings", "mergetree-settings", "format-settings"):
        family = mod.SETTINGS_SPLIT_FAMILIES[family_name]
        with tempfile.TemporaryDirectory() as temp:
            docs = Path(temp)
            dest = docs / (family["base_route"].lstrip("/") + ".mdx")
            content = (
                marker_generated_page(family_names)
                if family_name == "mergetree-settings"
                else generated_page(
                    family_names,
                    body_h1="Server Settings"
                    if family_name == "server-settings"
                    else None,
                )
            )
            if family_name == "mergetree-settings":
                content = content.replace(
                    'import SettingsInfoBlock from '
                    '"/snippets/components/SettingsInfoBlock/SettingsInfoBlock.jsx";\n\n',
                    "",
                    1,
                )
                content = content.replace(
                    '<SettingsInfoBlock type="Bool" default_value="0" />',
                    '<ExperimentalBadge/>\n'
                    '<SettingsInfoBlock type="Bool" default_value="0" />\n'
                    '<VersionHistory rows={[]}/>',
                    1,
                )
                explorer = (
                    f"\n## {family['browse_title']}\n\n"
                    f"<{family['component_name']} />\n"
                )
                content += explorer + explorer
            artifacts = mod.split_settings_page(
                dest, content, docs, family_name)
            by_path = {artifact.path: artifact.content for artifact in artifacts}

            root = by_path[dest]
            explorer_tag = (
                f'<{family["component_name"]} '
                f'href="{family["base_route"]}" />'
            )
            assert explorer_tag in root
            assert f"## {family['browse_title']}" in root
            assert root.count(explorer_tag) == 1
            assert root.count(f"## {family['browse_title']}") == 1
            assert "## filesystem_cache_alpha" not in root
            routes_script_path = (
                docs / "_site/customizations/settings-legacy-routes"
                / f"{family_name}.js"
            )
            routes_script = by_path[routes_script_path]
            assert "window.clickhouseSettingsLegacyRoutes" in routes_script
            assert family["base_route"] in routes_script
            assert (
                '"filesystem_cache_alpha":'
                f'"{family["base_route"]}/filesystem-cache"'
            ) in routes_script
            routes_script_path.parent.mkdir(parents=True, exist_ok=True)
            routes_script_path.write_text(routes_script, encoding="utf-8")
            assert lychee.collect_generated_setting_anchors(dest) == set(
                mod._parse_settings_legacy_routes_script(
                    routes_script, family_name
                )
            )
            if family_name == "server-settings":
                assert '<a id="server-settings"></a>' in root
                assert "# Server Settings" not in root
            if family_name == "mergetree-settings":
                assert mod.START_RE.search(root)
                assert mod.END_RE.search(root)

            component_path = docs / family["component_path"]
            explorer = by_path[component_path]
            component_declaration = (
                f'const {family["component_name"]} = '
                '({ href: baseRoute }) => {'
            )
            assert component_declaration in explorer
            component_start = explorer.index(
                component_declaration)
            assert component_start == 0
            assert explorer.index(
                "  const [entries] = useState(() => ("
            ) > component_start
            assert "window.location" not in explorer
            assert "w-full overflow-x-auto" in explorer
            assert "dark:border-white/10 dark:bg-transparent" in explorer
            assert "overflow-auto" not in explorer
            assert "maxHeight" not in explorer
            assert 'aria-label="Search settings"' in explorer
            assert (
                'placeholder="Search settings, e.g. parallel replicas or %materialized%"'
                in explorer
            )
            assert "const toPlainSearchTerms = (value) => value" in explorer
            assert ".split(/[^a-z0-9]+/)" in explorer
            assert 'term.endsWith("s")' in explorer
            assert 'const usesWildcard = normalizedSearch.includes("%")' in explorer
            assert 'normalizedSearch.replaceAll("%", "").trim().length > 0' in explorer
            assert "candidateTerm.startsWith(searchTerm)" in explorer
            assert "Search by words, or use % for wildcard patterns." not in explorer
            assert "mt-2 text-right text-xs" in explorer
            assert "const filteredEntries = isSearching" in explorer
            assert "const isOpen = isSearching || expandedGroups.has(key)" in explorer
            assert "No matching settings" in explorer
            assert (
                '"path":"/filesystem-cache'
                '#filesystem_cache_alpha"'
            ) in explorer

            navigation_path = dest.with_suffix("") / "navigation.json"
            navigation = json.loads(by_path[navigation_path])
            assert navigation["group"] == family["navigation_group"]
            assert navigation["directory"] == "none"
            base_route = family["base_route"].lstrip("/")
            if family.get("overview_as_page", False):
                assert "root" not in navigation
                assert navigation["pages"][0] == base_route
            else:
                assert navigation["root"] == base_route
                assert base_route not in navigation["pages"]

            manifest_path = dest.with_suffix("") / "manifest.json"
            assert manifest_path not in by_path
            anchor_routes = mod._parse_settings_legacy_routes_script(
                routes_script, family_name
            )
            assert anchor_routes["filesystem_cache_alpha"] == \
                family["base_route"] + "/filesystem-cache"
            generated_names = set()
            for path, page in by_path.items():
                if path.suffix == ".mdx" and path != dest:
                    assert page.count(mod.AUTOGENERATED_START) == 1
                    assert page.count(mod.AUTOGENERATED_END) == 1
                    assert mod.is_fully_autogenerated_page(page)
                    generated_names.update(setting_names(mod, page))
            assert generated_names == set(family_names)

            cache_path = docs / (
                family["base_route"].lstrip("/") + "/filesystem-cache.mdx")
            cache_page = by_path[cache_path]
            assert (
                f"title: 'filesystem_cache_* {family['detail_title_suffix']}'"
                in cache_page
            )
            if family_name == "mergetree-settings":
                assert (
                    'import { ExperimentalBadge } from '
                    '"/snippets/components/ExperimentalBadge/ExperimentalBadge.jsx";'
                    in cache_page
                )
                assert (
                    'import SettingsInfoBlock from '
                    '"/snippets/components/SettingsInfoBlock/SettingsInfoBlock.jsx";'
                    in cache_page
                )
                assert (
                    'import { VersionHistory } from '
                    '"/snippets/components/VersionHistory/VersionHistory.jsx";'
                    in cache_page
                )
                prefetch_page = by_path[
                    docs
                    / "reference/settings/merge-tree-settings/filesystem-prefetch.mdx"
                ]
                assert "import SettingsInfoBlock from " in prefetch_page
                assert "import ExperimentalBadge from " not in prefetch_page
                assert "import VersionHistory from " not in prefetch_page

    with tempfile.TemporaryDirectory() as temp:
        repo = Path(temp)
        docs = repo / "docs"
        current_manifests = {}
        for family_name, family in mod.SETTINGS_SPLIT_FAMILIES.items():
            anchor = (
                "unique_key_max_encoded_size"
                if family_name == "session-settings"
                else "unrelated_setting"
            )
            target = family["base_route"] + (
                "/unique-key"
                if family_name == "session-settings"
                else "/other"
            )
            current_manifests[family_name] = {
                "routes": [{
                    "prefix": anchor.rsplit("_", 1)[0],
                    "mode": "raw",
                    "target": target,
                }],
                "anchorRoutes": {anchor: target},
            }

        for family_name, family in mod.SETTINGS_SPLIT_FAMILIES.items():
            routes_path = mod._settings_legacy_routes_path(docs, family_name)
            routes_path.parent.mkdir(parents=True, exist_ok=True)
            routes_path.write_text(
                mod._settings_legacy_routes_script(
                    current_manifests[family_name]["anchorRoutes"],
                    family,
                ),
                encoding="utf-8",
            )
            contract_path = mod._settings_route_contract_path(
                repo, family_name
            )
            contract_path.parent.mkdir(parents=True, exist_ok=True)
            contract_path.write_text(
                mod._settings_route_contract(
                    current_manifests[family_name]["routes"]
                ),
                encoding="utf-8",
            )
        stale_link = (
            "[unique_key_max_encoded_size]"
            "(/reference/settings/session-settings/other"
            "#unique_key_max_encoded_size)"
        )
        assert mod._rewrite_setting_links_from_routes(
            stale_link, docs, current_manifests
        ) == (
            "[unique_key_max_encoded_size]"
            "(/reference/settings/session-settings/unique-key"
            "#unique_key_max_encoded_size)"
        )

        observed_beta_rewrite = []

        def fake_generate_artifacts(
                gen, binary, docs_dir, repo_root, generated_routes=None):
            del binary
            if gen["name"] in mod.SETTINGS_SPLIT_FAMILIES:
                family = mod.SETTINGS_SPLIT_FAMILIES[gen["name"]]
                return [mod.GeneratedArtifact(
                    mod._settings_legacy_routes_path(
                        docs_dir, gen["name"]
                    ),
                    mod._settings_legacy_routes_script(
                        current_manifests[gen["name"]]["anchorRoutes"],
                        family,
                    ),
                ), mod.GeneratedArtifact(
                    mod._settings_route_contract_path(
                        repo_root, gen["name"]
                    ),
                    mod._settings_route_contract(
                        current_manifests[gen["name"]]["routes"]
                    ),
                )]
            if gen["name"] == "beta-and-experimental":
                observed_beta_rewrite.append(
                    mod._rewrite_setting_links_from_routes(
                        stale_link, docs_dir, generated_routes)
                )
            return []

        mod.ALL_GENERATORS = mod.SETTINGS_GENERATORS
        mod.aggregate_generators = lambda docs_dir: []
        mod.table_engine_generators = lambda docs_dir: []
        mod.database_engine_generators = lambda docs_dir: []
        mod.data_type_generators = lambda docs_dir: []
        mod.format_generators = lambda docs_dir: []
        mod.table_function_generators = lambda docs_dir: []
        mod.window_function_generators = lambda docs_dir: []
        mod.generate_artifacts = fake_generate_artifacts
        mod.stale_settings_page_paths = (
            lambda family_name, artifacts, docs_dir: []
        )
        mod.reconcile_generated_artifacts = (
            lambda artifacts, stale_paths, docs_dir, **kwargs: 0
        )
        assert mod.main(["--docs-dir", str(docs), "--check"]) == 0
        assert observed_beta_rewrite == [
            (
                "[unique_key_max_encoded_size]"
                "(/reference/settings/session-settings/unique-key"
                "#unique_key_max_encoded_size)"
            )
        ]

        observed_beta_rewrite.clear()
        assert mod.main([
            "--docs-dir", str(docs), "--check", "--only", "session-settings",
        ]) == 0
        assert observed_beta_rewrite == [
            (
                "[unique_key_max_encoded_size]"
                "(/reference/settings/session-settings/unique-key"
                "#unique_key_max_encoded_size)"
            )
        ]

    print("OK: flat settings prefixes preserve coverage and top-level fragment routing")
    return 0


if __name__ == "__main__":
    sys.exit(main())
