//! MQTT topic validation, wildcard matching, and RabbitMQ `amq.topic` translation.

/// Validate an MQTT publish topic name (MQTT 3.1.1 §4.7.1 & MQTT 5.0 §4.7.1).
///
/// Topic names must be non-empty, must not contain NUL (`'\0'`), and must not contain
/// wildcard characters `'+'` or `'#'`.
pub fn is_valid_topic_name(topic: &str) -> bool {
    !topic.is_empty() && !topic.contains('\0') && !topic.contains('+') && !topic.contains('#')
}

/// Validate an MQTT subscription topic filter (MQTT 3.1.1 §4.7.1 & MQTT 5.0 §4.7.1).
///
/// - Must be non-empty and contain no NUL (`'\0'`).
/// - `'#'` may only occupy an entire level and must be the final level of the filter.
/// - `'+'` may only occupy an entire level.
pub fn is_valid_topic_filter(filter: &str) -> bool {
    if filter.is_empty() || filter.contains('\0') {
        return false;
    }
    let mut levels = filter.split('/').peekable();
    while let Some(level) = levels.next() {
        if level.contains('#') && (level != "#" || levels.peek().is_some()) {
            return false;
        }
        if level.contains('+') && level != "+" {
            return false;
        }
    }
    true
}

/// Exact MQTT topic filter matching (MQTT 3.1.1 §4.7 & MQTT 5.0 §4.7).
///
/// Enforces:
/// - `'+'` matches exactly one topic level (including an empty level).
/// - `'#'` matches zero or more trailing levels (including the parent level itself, e.g.
///   `"alerts/#"` matches `"alerts"` and `"alerts/cpu/high"`).
/// - Topics beginning with `'$'` (e.g. `"$SYS/..."`) do NOT match filters beginning with
///   `'#'` or `'+'`.
pub fn mqtt_topic_matches(filter: &str, topic: &str) -> bool {
    if !is_valid_topic_filter(filter) || !is_valid_topic_name(topic) {
        return false;
    }

    // MQTT 3.1.1 §4.7.2 / MQTT 5.0 §4.7.2: wildcard leading filter must not match '$'-prefixed topics.
    if topic.starts_with('$') && (filter.starts_with('#') || filter.starts_with('+')) {
        return false;
    }

    let mut f_levels = filter.split('/');
    let mut t_levels = topic.split('/');

    loop {
        match f_levels.next() {
            Some("#") => return f_levels.next().is_none(),
            Some("+") => {
                if t_levels.next().is_none() {
                    return false;
                }
            }
            Some(fl) => match t_levels.next() {
                Some(tl) if tl == fl => {}
                _ => return false,
            },
            None => return t_levels.next().is_none(),
        }
    }
}

/// Convert an MQTT publish topic (`sensors/room1/temp`) into an AMQP `amq.topic`
/// dot-delimited routing key (`sensors.room1.temp`).
pub fn mqtt_topic_to_amqp_routing_key(topic: &str) -> String {
    topic.replace('/', ".")
}

/// Convert an AMQP `amq.topic` dot-delimited routing key (`sensors.room1.temp`) into an
/// MQTT slash-delimited topic (`sensors/room1/temp`).
pub fn amqp_routing_key_to_mqtt_topic(routing_key: &str) -> String {
    routing_key.replace('.', "/")
}

/// Convert an MQTT subscription filter (`sensors/+/temp`, `alerts/#`) into a superset AMQP
/// `amq.topic` binding key (`sensors.#.temp`, `alerts.#`).
///
/// Mapping MQTT `+` to AMQP `#` guarantees that MQTT topic levels containing literal `.`
/// (e.g. `sensors/room.1/temp`, which becomes `sensors.room.1.temp` in `amq.topic`) still
/// reach the subscriber queue, where exact MQTT level semantics (`mqtt_topic_matches`) are
/// enforced before delivery.
pub fn mqtt_filter_to_amqp_binding_key(filter: &str) -> String {
    filter
        .split('/')
        .map(|level| match level {
            "+" | "#" => "#",
            other => other,
        })
        .collect::<Vec<_>>()
        .join(".")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_topic_names_and_filters() {
        assert!(is_valid_topic_name("sensors/room1/temp"));
        assert!(is_valid_topic_name("/leading"));
        assert!(is_valid_topic_name("$SYS/broker/clients"));
        assert!(!is_valid_topic_name(""));
        assert!(!is_valid_topic_name("sensors/+/temp"));
        assert!(!is_valid_topic_name("alerts/#"));
        assert!(!is_valid_topic_name("bad\0topic"));

        assert!(is_valid_topic_filter("#"));
        assert!(is_valid_topic_filter("+"));
        assert!(is_valid_topic_filter("+/+"));
        assert!(is_valid_topic_filter("sensors/+/temp"));
        assert!(is_valid_topic_filter("alerts/#"));
        assert!(is_valid_topic_filter("/finance"));
        assert!(!is_valid_topic_filter(""));
        assert!(!is_valid_topic_filter("sport/tennis#"));
        assert!(!is_valid_topic_filter("sport/tennis/#/ranking"));
        assert!(!is_valid_topic_filter("sport+"));
        assert!(!is_valid_topic_filter("sport/+tennis"));
    }

    #[test]
    fn mqtt_spec_wildcard_matching() {
        // Multi-level '#'
        assert!(mqtt_topic_matches(
            "sport/tennis/player1/#",
            "sport/tennis/player1"
        ));
        assert!(mqtt_topic_matches(
            "sport/tennis/player1/#",
            "sport/tennis/player1/ranking"
        ));
        assert!(mqtt_topic_matches(
            "sport/tennis/player1/#",
            "sport/tennis/player1/score/wimbledon"
        ));
        assert!(mqtt_topic_matches("#", "a/b/c"));
        assert!(mqtt_topic_matches("alerts/#", "alerts"));
        assert!(mqtt_topic_matches("alerts/#", "alerts/high/cpu"));
        assert!(!mqtt_topic_matches("alerts/#", "alert"));

        // Single-level '+'
        assert!(mqtt_topic_matches("sensors/+/temp", "sensors/room1/temp"));
        assert!(!mqtt_topic_matches(
            "sensors/+/temp",
            "sensors/room1/floor2/temp"
        ));
        assert!(mqtt_topic_matches("sport/tennis/+", "sport/tennis/player1"));
        assert!(mqtt_topic_matches("sport/tennis/+", "sport/tennis/"));
        assert!(!mqtt_topic_matches("sport/tennis/+", "sport/tennis"));
        assert!(mqtt_topic_matches("+/+", "/finance"));
        assert!(mqtt_topic_matches("/+", "/finance"));
        assert!(!mqtt_topic_matches("+", "/finance"));

        // '$' prefix protection
        assert!(!mqtt_topic_matches("#", "$SYS/broker/load"));
        assert!(!mqtt_topic_matches("+/monitor/Clients", "$SYS/monitor/Clients"));
        assert!(mqtt_topic_matches("$SYS/#", "$SYS/broker/load"));
        assert!(mqtt_topic_matches(
            "$SYS/monitor/+",
            "$SYS/monitor/Clients"
        ));
    }

    #[test]
    fn amqp_topic_translation_roundtrip() {
        assert_eq!(
            mqtt_topic_to_amqp_routing_key("sensors/room1/temp"),
            "sensors.room1.temp"
        );
        assert_eq!(
            amqp_routing_key_to_mqtt_topic("sensors.room1.temp"),
            "sensors/room1/temp"
        );
        assert_eq!(
            mqtt_filter_to_amqp_binding_key("sensors/+/temp"),
            "sensors.#.temp"
        );
        assert_eq!(mqtt_filter_to_amqp_binding_key("alerts/#"), "alerts.#");
        assert_eq!(mqtt_filter_to_amqp_binding_key("#"), "#");
        assert_eq!(mqtt_filter_to_amqp_binding_key("+"), "#");
    }
}
