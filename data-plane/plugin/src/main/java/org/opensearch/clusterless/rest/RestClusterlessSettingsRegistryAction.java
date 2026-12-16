/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.clusterless.rest;

import org.opensearch.Version;
import org.opensearch.common.settings.AbstractScopedSettings;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.IndexScopedSettings;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.rest.BaseRestHandler;
import org.opensearch.rest.BytesRestResponse;
import org.opensearch.rest.RestRequest;
import org.opensearch.transport.client.node.NodeClient;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * {@code GET /_clusterless/settings_registry}: every setting this node has registered, for the control plane's
 * settings registry. See {@link SettingsRegistry}.
 *
 * <p>Its own endpoint rather than part of {@code /_clusterless/status}: the registry is about 180 kB and fixed for the
 * life of the process, and status is polled. It answers for this node only; a fleet whose nodes register different
 * settings has to be intersected by whoever generates the file. An operator endpoint, and not tenant data, so it is
 * the same whatever {@code x-tenant-id} says. JSON unless {@code ?format=yaml}.
 *
 * <p>It also tells the control plane's tooling that the clusterless plugin is installed and running on the node it
 * asked: a node without it answers 404.
 */
public class RestClusterlessSettingsRegistryAction extends BaseRestHandler {

    private final ClusterSettings clusterSettings;
    private final IndexScopedSettings indexScopedSettings;

    public RestClusterlessSettingsRegistryAction(ClusterSettings clusterSettings, IndexScopedSettings indexScopedSettings) {
        this.clusterSettings = Objects.requireNonNull(clusterSettings, "clusterSettings");
        this.indexScopedSettings = Objects.requireNonNull(indexScopedSettings, "indexScopedSettings");
    }

    @Override
    public String getName() {
        return "clusterless_settings_registry";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(RestRequest.Method.GET, "/_clusterless/settings_registry"));
    }

    @Override
    public boolean canTripCircuitBreaker() {
        return false;
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
        return channel -> {
            try (XContentBuilder builder = channel.newBuilder()) {
                render(builder, clusterSettings, indexScopedSettings);
                channel.sendResponse(new BytesRestResponse(RestStatus.OK, builder));
            }
        };
    }

    /** The registry in the shape the control plane's {@code DeclaredSettings} reads. */
    static XContentBuilder render(XContentBuilder builder, ClusterSettings clusterSettings, IndexScopedSettings indexScopedSettings)
        throws IOException {
        builder.startObject();
        builder.field("version", Version.CURRENT.toString());
        scope(builder, "index", indexScopedSettings);
        scope(builder, "cluster", clusterSettings);
        return builder.endObject();
    }

    private static void scope(XContentBuilder builder, String name, AbstractScopedSettings settings) throws IOException {
        builder.startArray(name);
        for (SettingsRegistry.Entry entry : SettingsRegistry.of(settings)) {
            builder.startObject();
            builder.field("key", entry.key());
            builder.field("kind", entry.kind());
            builder.array("properties", entry.properties().toArray(new String[0]));
            builder.endObject();
        }
        builder.endArray();
    }
}
