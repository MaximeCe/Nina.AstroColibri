/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// Platform independent event produced by <see cref="KafkaAlertAdapter"/>
    /// from a Kafka alert payload plus its record headers. Mirrors the fields
    /// the plugin's event pipeline needs (compare with the REST
    /// EventResponse model) without referencing any NINA type.
    /// </summary>
    public class KafkaAlertEvent {

        /// <summary>Kafka record key used for deduplication.</summary>
        public string DedupeKey { get; set; } = "";

        /// <summary>event_id Kafka header.</summary>
        public string EventId { get; set; } = "";

        /// <summary>event_version Kafka header.</summary>
        public string EventVersion { get; set; } = "";

        /// <summary>update_type Kafka header (e.g. "new", "update").</summary>
        public string UpdateType { get; set; } = "";

        /// <summary>important Kafka header, normalized to bool.</summary>
        public bool Important { get; set; }

        /// <summary>changed_fields Kafka header (comma separated), if present.</summary>
        public string ChangedFields { get; set; } = "";

        /// <summary>Trigger id of the alert (REST: trigger_id).</summary>
        public string TriggerId { get; set; } = "";

        /// <summary>Source / DSO name (REST: source_name).</summary>
        public string SourceName { get; set; } = "";

        /// <summary>Right ascension in degrees (REST: ra).</summary>
        public double Ra { get; set; }

        /// <summary>Declination in degrees (REST: dec).</summary>
        public double Dec { get; set; }

        /// <summary>Classification (REST: classification).</summary>
        public string Classification { get; set; } = "";

        /// <summary>Transient type, e.g. "grb" (REST: type).</summary>
        public string Type { get; set; } = "";

        /// <summary>Alert type, e.g. "XRT_Pos" (REST: alert_type).</summary>
        public string AlertType { get; set; } = "";

        /// <summary>Alert time as delivered by the broker (REST: time).</summary>
        public string Time { get; set; } = "";

        /// <summary>Alert time parsed from the payload, if parseable.</summary>
        public DateTime? TimeUtc { get; set; }

        /// <summary>Link to the alert / circular (REST: url).</summary>
        public string Url { get; set; } = "";

        /// <summary>Link to the event page (REST: event_url).</summary>
        public string EventUrl { get; set; } = "";

        /// <summary>Transient flux value (REST: transient_flux).</summary>
        public string TransientFlux { get; set; } = "";

        /// <summary>Transient flux units (REST: transient_flux_units).</summary>
        public string TransientFluxUnits { get; set; } = "";

        /// <summary>Position error radius as string (REST: err).</summary>
        public string Err { get; set; } = "";

        /// <summary>Observatory / mission name, if present in the payload.</summary>
        public string Observatory { get; set; } = "";

        /// <summary>Topic the alert was consumed from.</summary>
        public string Topic { get; set; } = "";

        /// <summary>Raw JSON payload, kept for debugging / file dumps.</summary>
        public string RawJson { get; set; } = "";
    }
}