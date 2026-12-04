part of '../channel_messages_provider.dart';

// Channel history keeps partial reply evidence; full threads stay route-scoped.
const _maxCachedRepliesPerRoot = 256;
const _maxCachedReplies = 2048;

extension _ChannelHistoryPagination on ChannelMessagesNotifier {
  Future<ChannelWindowPage> _fetchWindowPage(
    RelaySessionNotifier session,
    ChannelPageCursor? cursor,
  ) async {
    final events = await session.queryRelay([_channelWindowFilter(cursor)]);
    return parseChannelWindowResponse(events, channelId, cursor);
  }

  NostrFilter _channelWindowFilter(ChannelPageCursor? cursor) => NostrFilter(
    kinds: EventKind.channelWindowPageKinds,
    tags: {
      '#h': [channelId],
    },
    limit: 50,
    until: cursor?.createdAt,
    extensions: {
      'top_level': true,
      'include_summaries': true,
      'include_aux': true,
      if (cursor != null) 'before_id': cursor.eventId,
    },
  );

  Future<(List<NostrEvent>, List<NostrEvent>)> _fetchNewestHistory(
    RelaySessionNotifier session,
    int initVersion,
  ) async {
    if (flatTimeline) {
      _usingChannelWindow = false;
      final history = await session.fetchHistory(
        NostrFilters.messages(channelId),
      );
      history.sort(compareChannelTimelineEventsChronologically);
      return (history, history.reversed.toList());
    }
    try {
      _initialWindowQueryInFlight = true;
      final pageVersion = ++_threadQuerySerial;
      final wireEvents = await session.queryRelay([_channelWindowFilter(null)]);
      if (!_isCurrentInit(initVersion)) {
        return const (<NostrEvent>[], <NostrEvent>[]);
      }
      final page = parseChannelWindowResponse(wireEvents, channelId, null);
      _initialWindowQueryInFlight = false;
      _windowStore = replaceNewestChannelWindow(
        _windowStore,
        page,
        retainLiveSummaryRootIds: _liveSummaryRootsDuringInitialWindowQuery,
      );
      _reconnectSummaries = const {};
      _liveSummaryRootsDuringInitialWindowQuery.clear();
      _pruneOffWindowReplies();
      _usingChannelWindow = true;
      _reconcilePageSummaries(page, pageVersion);
      _reachedOldest = !channelWindowHasMore(_windowStore);
      return (_windowEvents(), wireEvents);
    } catch (error) {
      if (!_isCurrentInit(initVersion)) rethrow;
      _initialWindowQueryInFlight = false;
      _liveSummaryRootsDuringInitialWindowQuery.clear();
      // Legacy history would re-run the timed-out work another way.
      // An access refusal must reach the outer cache-clearing handler. A
      // second transport cannot turn that refusal into a transient failure.
      if (isRelayDeadlineError(error) || isRelayChannelAccessDenied(error)) {
        rethrow;
      }
      debugPrint(
        '[ChannelMessagesNotifier] channel window unavailable for $channelId, falling back to WS history: $error',
      );
      _usingChannelWindow = false;
      final history = await session.fetchHistory(
        NostrFilters.messages(channelId),
      );
      history.sort(compareChannelTimelineEventsChronologically);
      return (history, history.reversed.toList());
    }
  }

  /// Reads the newest page again once the live REQ is admitted, for what was
  /// stored after the first read and before that admission. It only adds:
  /// what the first read showed stays unless this read carries its deletion,
  /// so a lagging replica cannot take a row away.
  Future<void> _confirmNewestPage(
    RelaySessionNotifier session,
    int initVersion,
    List<NostrEvent> firstWire,
    void Function(NostrEvent) onEvent,
    ({
      SavedMessageScope? scope,
      SavedMessageTicket? ticket,
      SavedMessageStore cache,
      Future<void>? after,
    })
    save,
  ) async {
    // A recount that lands during the read takes a newer version, so the
    // read's older snapshot can't replace it.
    final pageVersion = ++_threadQuerySerial;
    final List<NostrEvent> wire;
    try {
      wire = await session.queryRelay([_channelWindowFilter(null)]);
      parseChannelWindowResponse(wire, channelId, null);
    } catch (error, stackTrace) {
      if (_isCurrentInit(initVersion) && isRelayChannelAccessDenied(error)) {
        _denyAccess(error, stackTrace, save.cache, save.scope);
      }
      debugPrint(
        '[ChannelMessagesNotifier] confirming read failed for $channelId: $error',
      );
      return;
    }
    if (!_isCurrentInit(initVersion) || _accessDenial != null) return;
    // As on main, a live edit or deletion since the open retires the save.
    final ticket = save.ticket;
    final clean = ticket != null && save.cache.isCurrent(ticket);
    final firstIds = {for (final event in firstWire) event.id};
    final added = [
      for (final event in wire)
        if (!firstIds.contains(event.id)) event,
    ]..sort(compareChannelTimelineEventsChronologically);
    final known = {for (final event in _windowEvents()) event.id};
    final summaries = channelWindowThreadSummaries(_windowStore);
    final recounted = <String>{};
    bool? changed;
    _heldPublish = false;
    try {
      for (final event in added) {
        if (!known.contains(event.id) &&
            (EventKind.channelTimelineContentKinds.contains(event.kind) ||
                EventKind.channelAuxEventKinds.contains(event.kind))) {
          onEvent(event);
        }
      }
      for (final event in added) {
        final root = event.kind == EventKind.channelThreadSummary
            ? event.getTagValue('e')
            : null;
        if (root == null ||
            (_threadQueryVersions[root] ?? 0) > pageVersion ||
            _sameOrOlderSummary(summaries[root], event)) {
          continue;
        }
        recounted.add(root);
        _handleLiveEvent(event, summaryVersion: pageVersion);
      }
    } finally {
      changed = _heldPublish;
      _heldPublish = null;
    }
    if (changed != true || !_isCurrentInit(initVersion)) return;
    _publishWindow();
    if (!clean || !_hasListeners) return;
    // The first read and what this one added: it never saves less. Taken
    // after the merge, so its own edits and deletions don't retire it.
    final again = save.cache.capture(save.scope!, (
      channelId: channelId,
      rootId: '',
    ));
    // Only the recounts it applied replace the first read's.
    bool kept(NostrEvent event, bool first) =>
        event.kind != EventKind.channelThreadSummary ||
        recounted.contains(event.getTagValue('e')) != first;
    final events = [
      for (final event in firstWire)
        if (kept(event, true)) event,
      for (final event in added)
        if (kept(event, false)) event,
    ];
    await save.after;
    await _savePage(
      save.cache,
      again,
      events,
      () => _isCurrentInit(initVersion),
    );
  }

  /// Whether a recount is what the window shows, or older by its last
  /// reply, as from a lagging replica.
  bool _sameOrOlderSummary(
    ChannelWindowThreadSummary? known,
    NostrEvent event,
  ) {
    try {
      final next = parseChannelWindowThreadSummary(event);
      if (known == null) return false;
      if ((next.lastReplyAt ?? 0) < (known.lastReplyAt ?? 0)) return true;
      return known.replyCount == next.replyCount &&
          known.descendantCount == next.descendantCount &&
          known.lastReplyAt == next.lastReplyAt &&
          listEquals(known.participantPubkeys, next.participantPubkeys);
    } catch (_) {
      return true;
    }
  }

  Future<bool> _fetchOlder() async {
    if (_reachedOldest || _initInFlight || _accessDenial != null) return false;
    final initVersion = _initVersion;

    final session = _summarySession;
    if (_usingChannelWindow) {
      final cursor = channelWindowNextCursor(_windowStore);
      if (cursor == null) {
        _reachedOldest = true;
        return false;
      }
      try {
        final pageVersion = ++_threadQuerySerial;
        final page = await _fetchWindowPage(session, cursor);
        if (!_isCurrentInit(initVersion)) return false;
        _windowStore = appendOlderChannelWindow(_windowStore, page);
        _reconcilePageSummaries(page, pageVersion);
        _reachedOldest = !channelWindowHasMore(_windowStore);
        final flattened = _withDeepLinkEvents(_windowEvents());
        _lastKnownMessages = flattened;
        _reconcileRetainedSummaryPayloads(page.rows.map((row) => row.event));
        _historyState = AsyncData(flattened);
        unawaited(_fillNotices());
        return page.rows.isNotEmpty || page.aux.isNotEmpty;
      } catch (error) {
        debugPrint(
          '[ChannelMessagesNotifier] failed to fetch older channel window page for $channelId: $error',
        );
        return false;
      }
    }

    // Retained notification targets are isolated rows, not a history page.
    final oldest = _legacyHistoryCursor;
    if (oldest == null) return false;
    final older = await session.fetchHistory(
      NostrFilters.messages(
        channelId,
        limit: 100,
        until: oldest.createdAt,
        beforeId: oldest.eventId,
      ),
    );
    if (!_isCurrentInit(initVersion)) return false;
    if (older.isEmpty) {
      _reachedOldest = true;
      return false;
    }
    final preceding =
        older.where((event) => isOlderThanChannelCursor(event, oldest)).toList()
          ..sort(compareChannelTimelineEventsChronologically);
    if (preceding.isEmpty) return false;
    _legacyHistoryCursor = _nextCursor(preceding, oldest, 'Channel history');
    final currentIds = _historyState.value?.map((e) => e.id).toSet() ?? {};
    final deduped = preceding.where((e) => !currentIds.contains(e.id)).toList();
    // Advance even when a page consists entirely of previously retained rows.
    _historyState = _historyState.whenData((events) {
      final merged = [...deduped, ...events];
      merged.sort(compareChannelTimelineEventsChronologically);
      _lastKnownMessages = merged;
      return merged;
    });
    return true;
  }
}
