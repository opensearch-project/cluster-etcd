/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.clusterless.rest;

import org.opensearch.common.settings.AbstractScopedSettings;
import org.opensearch.common.settings.Setting;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * Every setting a scope has registered, as the control plane's settings registry describes them: key, how keys match it,
 * and its properties.
 *
 * <p>The control plane validates a tenant's settings against this (its {@code DeclaredSettings}), and wants it from a
 * node, as the node understands it, plugins included (its finding in {@code FINDINGS_FROM_THE_CONTROL_PLANE.md}, item 2).
 * The live registries are {@code ClusterSettings} and {@code IndexScopedSettings}, read through
 * {@link AbstractScopedSettings#getRegisteredSettings()}, which includes the affix and group templates
 * ({@code cluster.remote.*.seeds}, {@code index.analysis.}) that {@code getMatching("*")} leaves out, and which make a
 * registry more than a list of names. {@code BUILT_IN_CLUSTER_SETTINGS} and {@code BUILT_IN_INDEX_SETTINGS} would
 * quietly leave out every plugin's settings.
 *
 * <p>Names and properties only, never a value or a default: a filtered or secure setting is a registered name like any
 * other, and its value is not this endpoint's to show.
 */
public final class SettingsRegistry {

    /** A concrete key. */
    public static final String EXACT = "exact";
    /** A template containing {@code *}, which matches one namespace segment. */
    public static final String AFFIX = "affix";
    /** A key ending in {@code .}, which matches every key under it. */
    public static final String PREFIX = "prefix";

    /** One registered setting. {@code properties} are {@link Setting.Property} names, verbatim and in enum order. */
    public record Entry(String key, String kind, List<String> properties) {}

    private SettingsRegistry() {}

    /** The scope's settings, sorted by key, so that a regenerated registry diffs cleanly. */
    public static List<Entry> of(AbstractScopedSettings scope) {
        Objects.requireNonNull(scope, "scope");
        List<Entry> entries = new ArrayList<>();
        for (Setting<?> setting : scope.getRegisteredSettings()) {
            String key = setting.getKey();
            String kind = kindOf(setting);
            List<String> properties = new ArrayList<>();
            for (Setting.Property property : setting.getProperties()) {
                properties.add(property.name());
            }
            entries.add(new Entry(key, kind, List.copyOf(properties)));
        }
        entries.sort(Comparator.comparing(Entry::key));
        return List.copyOf(entries);
    }

    /**
     * From the setting's key class, then checked against the key itself, because the control plane relies on the two
     * agreeing: an {@code affix} key contains {@code *}, and a {@code prefix} key does not and ends with {@code .}. A
     * prefix setting is an {@code AffixKey} with no {@code *}, so the class alone does not decide it.
     *
     * @throws IllegalStateException if a key breaks that, so that it fails here and not in a tenant's request
     */
    static String kindOf(Setting<?> setting) {
        String key = setting.getKey();
        Setting.Key raw = setting.getRawKey();
        String kind;
        if (raw instanceof Setting.AffixKey) {
            kind = key.indexOf('*') >= 0 ? AFFIX : PREFIX;
        } else if (raw instanceof Setting.GroupKey) {
            // Checked before the concrete case, because GroupKey extends SimpleKey.
            kind = PREFIX;
        } else {
            kind = EXACT;
        }
        boolean agrees = switch (kind) {
            case AFFIX -> key.indexOf('*') >= 0;
            case PREFIX -> key.indexOf('*') < 0 && key.endsWith(".");
            default -> key.indexOf('*') < 0;
        };
        if (agrees == false) {
            throw new IllegalStateException("setting [" + key + "] is registered as " + kind + ", and its key does not read as one");
        }
        return kind;
    }
}
