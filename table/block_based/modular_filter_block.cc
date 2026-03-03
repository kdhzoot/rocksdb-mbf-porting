//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "table/block_based/modular_filter_block.h"

#include <array>

#include "monitoring/perf_context_imp.h"
#include "port/malloc.h"
#include "rocksdb/filter_policy.h"
#include "table/block_based/block_based_table_reader.h"
#include "table/block_based/filter_policy_internal.h"

namespace ROCKSDB_NAMESPACE {

ModularFilterBlockReader::ModularFilterBlockReader(
    const BlockBasedTable* t,
    CachableEntry<ParsedFullFilterBlock>&& filter_block,
    CachableEntry<ParsedFullFilterBlock>&& prefetch_filter_block)
    : FilterBlockReaderCommon<ParsedFullFilterBlock>(
          t, std::move(filter_block), std::move(prefetch_filter_block)) {}

std::unique_ptr<FilterBlockReader> ModularFilterBlockReader::Create(
    const BlockBasedTable* table, const ReadOptions& ro,
    FilePrefetchBuffer* prefetch_buffer, bool use_cache, bool prefetch,
    bool pin, BlockCacheLookupContext* lookup_context) {
  assert(table);
  assert(table->get_rep());
  assert(!pin || prefetch);

  CachableEntry<ParsedFullFilterBlock> filter_block;
  CachableEntry<ParsedFullFilterBlock> prefetch_filter_block;
  if (prefetch || !use_cache) {
    if (!table->get_rep()->prefetch_filter_handle.IsNull() &&
        table->get_rep()->mfilter_read_type != kSecondFilterBlock &&
        table->get_rep()->mfilter_read_type != kNoFilterBlock) {
      const Status prefetch_s =
          ReadFilterBlock(table, prefetch_buffer, ro, use_cache,
                          nullptr /* get_context */, lookup_context,
                          &prefetch_filter_block, true);
      if (!prefetch_s.ok()) {
        IGNORE_STATUS_IF_ERROR(prefetch_s);
        return std::unique_ptr<FilterBlockReader>();
      }
    }

    if (!table->get_rep()->filter_handle.IsNull() &&
        table->get_rep()->mfilter_read_type != kFirstFilterBlock &&
        table->get_rep()->mfilter_read_type != kNoFilterBlock) {
      const Status s = ReadFilterBlock(
          table, prefetch_buffer, ro, use_cache, nullptr /* get_context */,
          lookup_context, &filter_block, false);
      if (!s.ok()) {
        IGNORE_STATUS_IF_ERROR(s);
        return std::unique_ptr<FilterBlockReader>();
      }
    }

    if (use_cache && !pin) {
      filter_block.Reset();
      prefetch_filter_block.Reset();
    }
  }

  return std::unique_ptr<FilterBlockReader>(new ModularFilterBlockReader(
      table, std::move(filter_block), std::move(prefetch_filter_block)));
}

bool ModularFilterBlockReader::NeedFirstFilter() const {
  auto t = table()->get_rep()->mfilter_read_type;
  return t == kFirstFilterBlock || t == kBothFilterBlocks;
}

bool ModularFilterBlockReader::NeedSecondFilter() const {
  auto t = table()->get_rep()->mfilter_read_type;
  return t == kSecondFilterBlock || t == kBothFilterBlocks;
}

bool ModularFilterBlockReader::KeyMayMatch(
    const Slice& key, const Slice* const /*const_ikey_ptr*/,
    GetContext* get_context, BlockCacheLookupContext* lookup_context,
    const ReadOptions& read_options) {
  if (!whole_key_filtering()) {
    return true;
  }
  return MayMatch(key, get_context, lookup_context, read_options);
}

bool ModularFilterBlockReader::PrefixMayMatch(
    const Slice& prefix, const Slice* const /*const_ikey_ptr*/,
    GetContext* get_context, BlockCacheLookupContext* lookup_context,
    const ReadOptions& read_options) {
  return MayMatch(prefix, get_context, lookup_context, read_options);
}

bool ModularFilterBlockReader::MayMatch(
    const Slice& entry, GetContext* get_context,
    BlockCacheLookupContext* lookup_context,
    const ReadOptions& read_options) const {
  bool prefetch_match = true;
  bool next_match = true;

  if (NeedFirstFilter()) {
    CachableEntry<ParsedFullFilterBlock> prefetch_filter_block;
    const Status prefetch_s = GetOrReadFilterBlock(
        get_context, lookup_context, &prefetch_filter_block, read_options,
        true);
    if (!prefetch_s.ok()) {
      IGNORE_STATUS_IF_ERROR(prefetch_s);
      return true;
    }
    if (prefetch_filter_block.GetValue()) {
      FilterBitsReader* const prefetch_reader =
          prefetch_filter_block.GetValue()->filter_bits_reader();
      if (prefetch_reader) {
        prefetch_match = prefetch_reader->MayMatch(entry);
      }
    }
  }

  if (NeedSecondFilter() && prefetch_match) {
    CachableEntry<ParsedFullFilterBlock> filter_block;
    const Status s = GetOrReadFilterBlock(get_context, lookup_context,
                                          &filter_block, read_options, false);
    if (!s.ok()) {
      IGNORE_STATUS_IF_ERROR(s);
      return true;
    }
    if (filter_block.GetValue()) {
      FilterBitsReader* const reader = filter_block.GetValue()->filter_bits_reader();
      if (reader) {
        next_match = reader->MayMatch(entry);
      }
    }
  }

  bool match = prefetch_match && next_match;
  if (match) {
    PERF_COUNTER_ADD(bloom_sst_hit_count, 1);
  } else {
    PERF_COUNTER_ADD(bloom_sst_miss_count, 1);
  }
  return match;
}

void ModularFilterBlockReader::KeysMayMatch(
    MultiGetRange* range, BlockCacheLookupContext* lookup_context,
    const ReadOptions& read_options) {
  if (!whole_key_filtering()) {
    return;
  }
  MayMatch(range, nullptr, lookup_context, read_options);
}

void ModularFilterBlockReader::PrefixesMayMatch(
    MultiGetRange* range, const SliceTransform* prefix_extractor,
    BlockCacheLookupContext* lookup_context, const ReadOptions& read_options) {
  MayMatch(range, prefix_extractor, lookup_context, read_options);
}

void ModularFilterBlockReader::MayMatch(
    MultiGetRange* range, const SliceTransform* prefix_extractor,
    BlockCacheLookupContext* lookup_context,
    const ReadOptions& read_options) const {
  std::array<Slice*, MultiGetContext::MAX_BATCH_SIZE> keys;
  std::array<bool, MultiGetContext::MAX_BATCH_SIZE> may_match = {{true}};
  autovector<Slice, MultiGetContext::MAX_BATCH_SIZE> prefixes;
  int num_keys = 0;
  MultiGetRange filter_range(*range, range->begin(), range->end());
  for (auto iter = filter_range.begin(); iter != filter_range.end(); ++iter) {
    if (!prefix_extractor) {
      keys[num_keys++] = &iter->ukey_without_ts;
    } else if (prefix_extractor->InDomain(iter->ukey_without_ts)) {
      prefixes.emplace_back(prefix_extractor->Transform(iter->ukey_without_ts));
      keys[num_keys++] = &prefixes.back();
    } else {
      filter_range.SkipKey(iter);
    }
  }
  if (num_keys == 0) {
    return;
  }

  if (NeedFirstFilter()) {
    CachableEntry<ParsedFullFilterBlock> prefetch_filter_block;
    const Status prefetch_s = GetOrReadFilterBlock(
        range->begin()->get_context, lookup_context, &prefetch_filter_block,
        read_options, true);
    if (!prefetch_s.ok()) {
      IGNORE_STATUS_IF_ERROR(prefetch_s);
      return;
    }
    if (prefetch_filter_block.GetValue()) {
      FilterBitsReader* const prefetch_reader =
          prefetch_filter_block.GetValue()->filter_bits_reader();
      if (prefetch_reader) {
        prefetch_reader->MayMatch(num_keys, keys.data(), may_match.data());
      }
    }
  }

  bool any_may_match = false;
  for (int i = 0; i < num_keys; ++i) {
    if (may_match[i]) {
      any_may_match = true;
      break;
    }
  }

  if (NeedSecondFilter() && any_may_match) {
    CachableEntry<ParsedFullFilterBlock> filter_block;
    const Status s = GetOrReadFilterBlock(range->begin()->get_context,
                                          lookup_context, &filter_block,
                                          read_options, false);
    if (!s.ok()) {
      IGNORE_STATUS_IF_ERROR(s);
      return;
    }
    if (filter_block.GetValue()) {
      FilterBitsReader* const reader = filter_block.GetValue()->filter_bits_reader();
      if (reader) {
        std::array<bool, MultiGetContext::MAX_BATCH_SIZE> second_match = {
            {true}};
        reader->MayMatch(num_keys, keys.data(), second_match.data());
        for (int i = 0; i < num_keys; ++i) {
          may_match[i] = may_match[i] && second_match[i];
        }
      }
    }
  }

  int i = 0;
  for (auto iter = filter_range.begin(); iter != filter_range.end(); ++iter) {
    if (!may_match[i]) {
      range->SkipKey(iter);
      PERF_COUNTER_ADD(bloom_sst_miss_count, 1);
    } else {
      PerfContext* perf_ctx = get_perf_context();
      perf_ctx->bloom_sst_hit_count++;
    }
    ++i;
  }
}

size_t ModularFilterBlockReader::ApproximateMemoryUsage() const {
  size_t usage = ApproximateFilterBlockMemoryUsage();
#ifdef ROCKSDB_MALLOC_USABLE_SIZE
  usage += malloc_usable_size(const_cast<ModularFilterBlockReader*>(this));
#else
  usage += sizeof(*this);
#endif
  return usage;
}

}  // namespace ROCKSDB_NAMESPACE
