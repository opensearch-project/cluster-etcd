/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.clusterless.rest;

import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.IndexScopedSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.common.xcontent.yaml.YamlXContent;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.rest.FakeRestChannel;
import org.opensearch.test.rest.FakeRestRequest;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * The settings registry this node serves, read from real registries: the built-in settings, and settings registered the
 * way a plugin registers them, which is what a copy of the built-in lists would leave out.
 */
public class SettingsRegistryTests extends OpenSearchTestCase {

    /** An affix template a plugin adds to the cluster scope. */
    private static final Setting<String> PLUGIN_AFFIX = Setting.affixKeySetting(
        "cluster.clusterless_test.",
        "endpoint",
        key -> Setting.simpleString(key, Setting.Property.NodeScope, Setting.Property.Dynamic)
    );

    /** A group setting a plugin adds to the index scope. */
    private static final Setting<Settings> PLUGIN_GROUP = Setting.groupSetting("index.clusterless_test.", Setting.Property.IndexScope);

    private final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, with(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS, PLUGIN_AFFIX));
    private final IndexScopedSettings indexSettings = new IndexScopedSettings(
        Settings.EMPTY,
        with(IndexScopedSettings.BUILT_IN_INDEX_SETTINGS, PLUGIN_GROUP)
    );

    public void testEveryConcreteKeyIsListedWithItsPropertiesVerbatim() {
        Map<String, SettingsRegistry.Entry> listed = byKey(SettingsRegistry.of(clusterSettings));

        for (Setting<?> setting : clusterSettings.getMatching("*")) {
            SettingsRegistry.Entry entry = listed.get(setting.getKey());
            assertNotNull(setting.getKey() + " is listed", entry);
            assertEquals(setting.getKey(), SettingsRegistry.EXACT, entry.kind());
            assertEquals(setting.getKey(), setting.getProperties().stream().map(Enum::name).toList(), entry.properties());
        }
    }

    public void testTemplatesAreListedWithTheirKind() {
        // The half getMatching("*") leaves out, and the reason this uses getRegisteredSettings().
        Map<String, SettingsRegistry.Entry> cluster = byKey(SettingsRegistry.of(clusterSettings));
        Map<String, SettingsRegistry.Entry> index = byKey(SettingsRegistry.of(indexSettings));

        assertEquals(SettingsRegistry.AFFIX, cluster.get("cluster.remote.*.seeds").kind());
        assertEquals(SettingsRegistry.PREFIX, index.get("index.analysis.").kind());
    }

    public void testAPluginsTemplatesAreListedToo() {
        // What BUILT_IN_CLUSTER_SETTINGS and BUILT_IN_INDEX_SETTINGS alone would quietly leave out.
        Map<String, SettingsRegistry.Entry> cluster = byKey(SettingsRegistry.of(clusterSettings));
        Map<String, SettingsRegistry.Entry> index = byKey(SettingsRegistry.of(indexSettings));

        SettingsRegistry.Entry affix = cluster.get("cluster.clusterless_test.*.endpoint");
        assertNotNull(cluster.keySet().stream().filter(k -> k.contains("clusterless_test")).toList().toString(), affix);
        assertEquals(SettingsRegistry.AFFIX, affix.kind());
        assertEquals(List.of("Dynamic", "NodeScope"), affix.properties());
        assertEquals(SettingsRegistry.PREFIX, index.get("index.clusterless_test.").kind());
    }

    public void testTheKindsAgreeWithTheirKeys() {
        // The invariant the control plane's loader relies on.
        for (SettingsRegistry.Entry entry : concat(SettingsRegistry.of(clusterSettings), SettingsRegistry.of(indexSettings))) {
            switch (entry.kind()) {
                case SettingsRegistry.AFFIX -> assertTrue(entry.key(), entry.key().contains("*"));
                case SettingsRegistry.PREFIX -> assertTrue(entry.key(), entry.key().contains("*") == false && entry.key().endsWith("."));
                default -> assertFalse(entry.key(), entry.key().contains("*"));
            }
        }
    }

    public void testSettingsThatATenantMayNotSetSaySo() {
        Map<String, SettingsRegistry.Entry> index = byKey(SettingsRegistry.of(indexSettings));

        assertTrue(index.get("index.number_of_shards").properties().contains("Final"));
        assertTrue(index.get("index.version.created").properties().contains("PrivateIndex"));
    }

    public void testTheDocumentIsTheShapeTheControlPlaneReadsAndTheSameEveryTime() throws Exception {
        BytesReference first = BytesReference.bytes(RestClusterlessSettingsRegistryAction.render(JsonXContent.contentBuilder(), clusterSettings, indexSettings));
        BytesReference second = BytesReference.bytes(RestClusterlessSettingsRegistryAction.render(JsonXContent.contentBuilder(), clusterSettings, indexSettings));
        assertEquals("two requests, the same bytes", first, second);

        Map<String, Object> document = XContentHelper.convertToMap(first, false, XContentType.JSON).v2();
        assertEquals(org.opensearch.Version.CURRENT.toString(), document.get("version"));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> index = (List<Map<String, Object>>) document.get("index");
        assertEquals(Set.of("key", "kind", "properties"), index.get(0).keySet());
        List<String> keys = index.stream().map(entry -> (String) entry.get("key")).toList();
        assertEquals("sorted by key", keys.stream().sorted().toList(), keys);
        logger.info("registry: {} index and {} cluster settings", index.size(), ((List<?>) document.get("cluster")).size());
    }

    public void testTheEndpointAnswersInYamlWhenAsked() throws Exception {
        RestClusterlessSettingsRegistryAction handler = new RestClusterlessSettingsRegistryAction(clusterSettings, indexSettings);
        FakeRestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withPath("/_clusterless/settings_registry")
            .withParams(new java.util.HashMap<>(Map.of("format", "yaml")))
            .build();
        FakeRestChannel channel = new FakeRestChannel(request, false, 1);

        handler.handleRequest(request, channel, null);

        assertEquals(200, channel.capturedResponse().status().getStatus());
        assertEquals(YamlXContent.yamlXContent.mediaType().mediaTypeWithoutParameters(), channel.capturedResponse().contentType().split(";")[0]);
        Map<String, Object> document = XContentHelper.convertToMap(channel.capturedResponse().content(), false, XContentType.YAML).v2();
        assertTrue(document.containsKey("index"));
        assertTrue(document.containsKey("cluster"));
    }

    private static Set<Setting<?>> with(Set<Setting<?>> builtIn, Setting<?> added) {
        Set<Setting<?>> settings = new HashSet<>(builtIn);
        settings.add(added);
        return settings;
    }

    private static Map<String, SettingsRegistry.Entry> byKey(List<SettingsRegistry.Entry> entries) {
        return entries.stream().collect(Collectors.toMap(SettingsRegistry.Entry::key, Function.identity()));
    }

    private static List<SettingsRegistry.Entry> concat(List<SettingsRegistry.Entry> a, List<SettingsRegistry.Entry> b) {
        return java.util.stream.Stream.concat(a.stream(), b.stream()).toList();
    }
}
