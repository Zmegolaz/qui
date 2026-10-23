// Copyright (c) 2025-2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package collector

import (
	"context"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog/log"

	"github.com/autobrr/qui/internal/models"
	"github.com/autobrr/qui/internal/qbittorrent"
	"github.com/autobrr/qui/internal/trackergroup"
)

type TorrentCollector struct {
	syncManager               *qbittorrent.SyncManager
	clientPool                *qbittorrent.ClientPool
	trackerCustomizationStore *models.TrackerCustomizationStore

	torrentsDownloadingDesc      *prometheus.Desc
	torrentsSeedingDesc          *prometheus.Desc
	torrentsPausedDesc           *prometheus.Desc
	torrentsErrorDesc            *prometheus.Desc
	torrentsCheckingDesc         *prometheus.Desc
	torrentsByStatusDesc         *prometheus.Desc
	sessionDownload              *prometheus.Desc
	sessionUpload                *prometheus.Desc
	allTimeDownload              *prometheus.Desc
	allTimeUpload                *prometheus.Desc
	instanceConnectionStatusDesc *prometheus.Desc
	scrapeErrorsDesc             *prometheus.Desc
	trackerTorrentsDesc          *prometheus.Desc
	trackerUploadedDesc          *prometheus.Desc
	trackerDownloadedDesc        *prometheus.Desc
	trackerTotalSizeDesc         *prometheus.Desc
	sessionDlRateLimitDesc       *prometheus.Desc
	sessionUpRateLimitDesc       *prometheus.Desc
	dhtNodesDesc                 *prometheus.Desc
	torrentsPerCategoryDesc      *prometheus.Desc
	torrentsSizePerCategoryDesc  *prometheus.Desc
	torrentsPerTagDesc           *prometheus.Desc
	torrentsSizePerTagDesc       *prometheus.Desc
	totalPeerConnectionsDesc     *prometheus.Desc
	altSpeedLimitsDesc           *prometheus.Desc
}

func NewTorrentCollector(syncManager *qbittorrent.SyncManager, clientPool *qbittorrent.ClientPool, trackerCustomizationStore *models.TrackerCustomizationStore) *TorrentCollector {
	return &TorrentCollector{
		syncManager:               syncManager,
		clientPool:                clientPool,
		trackerCustomizationStore: trackerCustomizationStore,

		torrentsDownloadingDesc: prometheus.NewDesc(
			"qbittorrent_torrents_downloading",
			"Number of downloading torrents by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		torrentsSeedingDesc: prometheus.NewDesc(
			"qbittorrent_torrents_seeding",
			"Number of seeding torrents by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		torrentsPausedDesc: prometheus.NewDesc(
			"qbittorrent_torrents_paused",
			"Number of paused torrents by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		torrentsErrorDesc: prometheus.NewDesc(
			"qbittorrent_torrents_error",
			"Number of torrents in error state by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		torrentsCheckingDesc: prometheus.NewDesc(
			"qbittorrent_torrents_checking",
			"Number of torrents being checked by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		torrentsByStatusDesc: prometheus.NewDesc(
			"qbittorrent_torrents_status_count",
			"Number of torrents by status and instance",
			[]string{"instance_id", "instance_name", "status"},
			nil,
		),
		sessionDownload: prometheus.NewDesc(
			"qbittorrent_session_download_bytes",
			"Total downloaded data in bytes per session by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		sessionUpload: prometheus.NewDesc(
			"qbittorrent_session_upload_bytes",
			"Total uploaded data in bytes per session by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		allTimeDownload: prometheus.NewDesc(
			"qbittorrent_alltime_download_bytes",
			"Total downloaded data in bytes by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		allTimeUpload: prometheus.NewDesc(
			"qbittorrent_alltime_upload_bytes",
			"Total uploaded data in bytes by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		instanceConnectionStatusDesc: prometheus.NewDesc(
			"qbittorrent_instance_connection_status",
			"Connection status of qBittorrent instance (1=connected, 0=disconnected)",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		scrapeErrorsDesc: prometheus.NewDesc(
			"qbittorrent_scrape_errors_total",
			"Total number of scrape errors by instance",
			[]string{"instance_id", "instance_name", "type"},
			nil,
		),
		trackerTorrentsDesc: prometheus.NewDesc(
			"qbittorrent_tracker_torrents",
			"Number of torrents by tracker",
			[]string{"instance_id", "instance_name", "tracker_name"},
			nil,
		),
		trackerUploadedDesc: prometheus.NewDesc(
			"qbittorrent_tracker_uploaded_bytes",
			"Total uploaded data in bytes by tracker",
			[]string{"instance_id", "instance_name", "tracker_name"},
			nil,
		),
		trackerDownloadedDesc: prometheus.NewDesc(
			"qbittorrent_tracker_downloaded_bytes",
			"Total downloaded data in bytes by tracker",
			[]string{"instance_id", "instance_name", "tracker_name"},
			nil,
		),
		trackerTotalSizeDesc: prometheus.NewDesc(
			"qbittorrent_tracker_total_size_bytes",
			"Total content size in bytes by tracker",
			[]string{"instance_id", "instance_name", "tracker_name"},
			nil,
		),
		sessionDlRateLimitDesc: prometheus.NewDesc(
			"qbittorrent_session_dl_rate_limit_bytes",
			"Download rate limit in bytes/sec for the session by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		sessionUpRateLimitDesc: prometheus.NewDesc(
			"qbittorrent_session_up_rate_limit_bytes",
			"Upload rate limit in bytes/sec for the session by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		dhtNodesDesc: prometheus.NewDesc(
			"qbittorrent_dht_nodes_count",
			"Number of DHT nodes for the instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		torrentsPerCategoryDesc: prometheus.NewDesc(
			"qbittorrent_torrents_category_count",
			"Number of torrents per category by instance",
			[]string{"instance_id", "instance_name", "category"},
			nil,
		),
		torrentsSizePerCategoryDesc: prometheus.NewDesc(
			"qbittorrent_torrents_category_bytes",
			"Total torrent size in bytes per category by instance",
			[]string{"instance_id", "instance_name", "category"},
			nil,
		),
		torrentsPerTagDesc: prometheus.NewDesc(
			"qbittorrent_torrents_tag_count",
			"Number of torrents per tag by instance",
			[]string{"instance_id", "instance_name", "tag"},
			nil,
		),
		torrentsSizePerTagDesc: prometheus.NewDesc(
			"qbittorrent_torrents_tag_bytes",
			"Total torrent size in bytes per tag by instance",
			[]string{"instance_id", "instance_name", "tag"},
			nil,
		),
		totalPeerConnectionsDesc: prometheus.NewDesc(
			"qbittorrent_peer_connections_count",
			"Total number of peer connections by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
		altSpeedLimitsDesc: prometheus.NewDesc(
			"qbittorrent_alt_speed_limits_enabled",
			"1 if alt speed limits are enabled, 0 otherwise, by instance",
			[]string{"instance_id", "instance_name"},
			nil,
		),
	}
}

func (c *TorrentCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.torrentsDownloadingDesc
	ch <- c.torrentsSeedingDesc
	ch <- c.torrentsPausedDesc
	ch <- c.torrentsErrorDesc
	ch <- c.torrentsCheckingDesc
	ch <- c.torrentsByStatusDesc
	ch <- c.sessionDownload
	ch <- c.sessionUpload
	ch <- c.allTimeDownload
	ch <- c.allTimeUpload
	ch <- c.instanceConnectionStatusDesc
	ch <- c.scrapeErrorsDesc
	ch <- c.trackerTorrentsDesc
	ch <- c.trackerUploadedDesc
	ch <- c.trackerDownloadedDesc
	ch <- c.trackerTotalSizeDesc
	ch <- c.sessionDlRateLimitDesc
	ch <- c.sessionUpRateLimitDesc
	ch <- c.dhtNodesDesc
	ch <- c.torrentsPerCategoryDesc
	ch <- c.torrentsSizePerCategoryDesc
	ch <- c.torrentsPerTagDesc
	ch <- c.torrentsSizePerTagDesc
	ch <- c.totalPeerConnectionsDesc
	ch <- c.altSpeedLimitsDesc
}

func (c *TorrentCollector) reportError(ch chan<- prometheus.Metric, instanceIDStr, instanceName, errorType string) {
	ch <- prometheus.MustNewConstMetric(
		c.scrapeErrorsDesc,
		prometheus.CounterValue,
		1,
		instanceIDStr,
		instanceName,
		errorType,
	)
}

func (c *TorrentCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if c.clientPool == nil {
		log.Debug().Msg("ClientPool is nil, skipping metrics collection")
		return
	}

	var trackerCustomizations []*models.TrackerCustomization
	if c.trackerCustomizationStore != nil {
		var err error
		trackerCustomizations, err = c.trackerCustomizationStore.List(ctx)
		if err != nil {
			log.Warn().Err(err).Msg("Failed to load tracker customizations for metrics")
		}
	}

	mapper := trackergroup.New(trackerCustomizations)

	instances := c.clientPool.GetAllInstances(ctx)

	log.Debug().Int("instances", len(instances)).Msg("Collecting metrics for instances")

	for _, instance := range instances {
		instanceIDStr := strconv.Itoa(instance.ID)
		instanceName := instance.Name

		connected := 0.0
		var err error
		if instance.IsActive {
			_, err = c.clientPool.GetClient(ctx, instance.ID)
			if err == nil && c.clientPool.IsHealthy(instance.ID) {
				connected = 1.0
			}
		} else {
			log.Debug().
				Int("instanceID", instance.ID).
				Str("instanceName", instanceName).
				Msg("Skipping metrics connection attempt for disabled instance")
		}

		ch <- prometheus.MustNewConstMetric(
			c.instanceConnectionStatusDesc,
			prometheus.GaugeValue,
			connected,
			instanceIDStr,
			instanceName,
		)

		if !instance.IsActive {
			continue
		}

		if connected == 0 {
			log.Debug().
				Err(err).
				Int("instanceID", instance.ID).
				Str("instanceName", instanceName).
				Msg("Skipping metrics for disconnected instance")
			continue
		}

		if c.syncManager == nil {
			log.Debug().Msg("SyncManager is nil, skipping torrent metrics")
			continue
		}

		response, err := c.syncManager.ListTorrents(ctx, qbittorrent.TorrentListView{InstanceID: instance.ID, NoRows: true, SidebarCounts: true, WithHelperTorrents: true})
		if err != nil {
			log.Warn().
				Err(err).
				Int("instanceID", instance.ID).
				Str("instanceName", instanceName).
				Msg("Failed to get torrents with filters for metrics")
			c.reportError(ch, instanceIDStr, instanceName, "torrent_counts")
			continue
		}

		if response != nil && response.Counts != nil && response.Counts.Status != nil {
			c.collectStatusCounts(ch, response.Counts.Status, instanceIDStr, instanceName)
			c.collectTrackerGroups(ctx, ch, instance.ID, mapper, instanceIDStr, instanceName)
		}

		if response != nil && response.ServerState != nil {
			c.collectServerState(ch, response, instanceIDStr, instanceName)
		}

		if response != nil && response.Counts != nil {
			c.collectLabelCounts(ch, response.Counts, instanceIDStr, instanceName)
		}

		log.Debug().
			Int("instanceID", instance.ID).
			Str("instanceName", instanceName).
			Msg("Collected metrics for instance")
	}
}

func (c *TorrentCollector) collectStatusCounts(ch chan<- prometheus.Metric, status map[string]int, instanceIDStr, instanceName string) {
	if downloading, ok := status["downloading"]; ok {
		ch <- prometheus.MustNewConstMetric(
			c.torrentsDownloadingDesc,
			prometheus.GaugeValue,
			float64(downloading),
			instanceIDStr,
			instanceName,
		)
	}

	if seeding, ok := status["seeding"]; ok {
		ch <- prometheus.MustNewConstMetric(
			c.torrentsSeedingDesc,
			prometheus.GaugeValue,
			float64(seeding),
			instanceIDStr,
			instanceName,
		)
	}

	if paused, ok := status["paused"]; ok {
		ch <- prometheus.MustNewConstMetric(
			c.torrentsPausedDesc,
			prometheus.GaugeValue,
			float64(paused),
			instanceIDStr,
			instanceName,
		)
	}

	if errored, ok := status["errored"]; ok {
		ch <- prometheus.MustNewConstMetric(
			c.torrentsErrorDesc,
			prometheus.GaugeValue,
			float64(errored),
			instanceIDStr,
			instanceName,
		)
	}

	if checking, ok := status["checking"]; ok {
		ch <- prometheus.MustNewConstMetric(
			c.torrentsCheckingDesc,
			prometheus.GaugeValue,
			float64(checking),
			instanceIDStr,
			instanceName,
		)
	}

	for name, count := range status {
		ch <- prometheus.MustNewConstMetric(
			c.torrentsByStatusDesc,
			prometheus.GaugeValue,
			float64(count),
			instanceIDStr,
			instanceName,
			name,
		)
	}
}

func (c *TorrentCollector) collectTrackerGroups(ctx context.Context, ch chan<- prometheus.Metric, instanceID int, mapper *trackergroup.Mapper, instanceIDStr, instanceName string) {
	groups, groupsErr := c.syncManager.TrackerGroups(ctx, instanceID, mapper)
	if groupsErr != nil {
		log.Warn().
			Err(groupsErr).
			Int("instanceID", instanceID).
			Str("instanceName", instanceName).
			Msg("Failed to group torrents by tracker for metrics")
		c.reportError(ch, instanceIDStr, instanceName, "tracker_groups")
	}
	for trackerName, stats := range mergeByName(groups) {
		ch <- prometheus.MustNewConstMetric(
			c.trackerTorrentsDesc,
			prometheus.GaugeValue,
			float64(stats.Count),
			instanceIDStr,
			instanceName,
			trackerName,
		)
		ch <- prometheus.MustNewConstMetric(
			c.trackerUploadedDesc,
			prometheus.GaugeValue,
			float64(stats.Uploaded),
			instanceIDStr,
			instanceName,
			trackerName,
		)
		ch <- prometheus.MustNewConstMetric(
			c.trackerDownloadedDesc,
			prometheus.GaugeValue,
			float64(stats.Downloaded),
			instanceIDStr,
			instanceName,
			trackerName,
		)
		ch <- prometheus.MustNewConstMetric(
			c.trackerTotalSizeDesc,
			prometheus.GaugeValue,
			float64(stats.TotalSize),
			instanceIDStr,
			instanceName,
			trackerName,
		)
	}
}

func (c *TorrentCollector) collectServerState(ch chan<- prometheus.Metric, response *qbittorrent.TorrentResponse, instanceIDStr, instanceName string) {
	stats := response.ServerState
	ch <- prometheus.MustNewConstMetric(
		c.sessionDownload,
		prometheus.CounterValue,
		float64(stats.DlInfoData),
		instanceIDStr,
		instanceName,
	)
	ch <- prometheus.MustNewConstMetric(
		c.sessionUpload,
		prometheus.CounterValue,
		float64(stats.UpInfoData),
		instanceIDStr,
		instanceName,
	)
	ch <- prometheus.MustNewConstMetric(
		c.allTimeDownload,
		prometheus.CounterValue,
		float64(stats.AlltimeDl),
		instanceIDStr,
		instanceName,
	)
	ch <- prometheus.MustNewConstMetric(
		c.allTimeUpload,
		prometheus.CounterValue,
		float64(stats.AlltimeUl),
		instanceIDStr,
		instanceName,
	)
	ch <- prometheus.MustNewConstMetric(
		c.sessionDlRateLimitDesc,
		prometheus.GaugeValue,
		float64(stats.DlRateLimit),
		instanceIDStr,
		instanceName,
	)
	ch <- prometheus.MustNewConstMetric(
		c.sessionUpRateLimitDesc,
		prometheus.GaugeValue,
		float64(stats.UpRateLimit),
		instanceIDStr,
		instanceName,
	)
	ch <- prometheus.MustNewConstMetric(
		c.dhtNodesDesc,
		prometheus.GaugeValue,
		float64(stats.DhtNodes),
		instanceIDStr,
		instanceName,
	)
	ch <- prometheus.MustNewConstMetric(
		c.totalPeerConnectionsDesc,
		prometheus.GaugeValue,
		float64(stats.TotalPeerConnections),
		instanceIDStr,
		instanceName,
	)
	alt := 0.0
	if stats.UseAltSpeedLimits {
		alt = 1.0
	}
	ch <- prometheus.MustNewConstMetric(
		c.altSpeedLimitsDesc,
		prometheus.GaugeValue,
		alt,
		instanceIDStr,
		instanceName,
	)
}

func (c *TorrentCollector) collectLabelCounts(ch chan<- prometheus.Metric, counts *qbittorrent.TorrentCounts, instanceIDStr, instanceName string) {
	emitLabelValues(ch, c.torrentsPerCategoryDesc, counts.Categories, instanceIDStr, instanceName)
	emitLabelValues(ch, c.torrentsSizePerCategoryDesc, counts.CategorySizes, instanceIDStr, instanceName)
	emitLabelValues(ch, c.torrentsPerTagDesc, counts.Tags, instanceIDStr, instanceName)
	emitLabelValues(ch, c.torrentsSizePerTagDesc, counts.TagSizes, instanceIDStr, instanceName)
}

func emitLabelValues[V int | int64](ch chan<- prometheus.Metric, desc *prometheus.Desc, values map[string]V, instanceIDStr, instanceName string) {
	for label, value := range values {
		if label == "" {
			label = "_"
		}
		ch <- prometheus.MustNewConstMetric(
			desc,
			prometheus.GaugeValue,
			float64(value),
			instanceIDStr,
			instanceName,
			label,
		)
	}
}

func mergeByName(groups map[trackergroup.Group]qbittorrent.TrackerTransferStats) map[string]qbittorrent.TrackerTransferStats {
	byName := make(map[string]qbittorrent.TrackerTransferStats, len(groups))
	for group, stats := range groups {
		total := byName[group.Name]
		total.Count += stats.Count
		total.Uploaded += stats.Uploaded
		total.Downloaded += stats.Downloaded
		total.TotalSize += stats.TotalSize
		byName[group.Name] = total
	}
	return byName
}
