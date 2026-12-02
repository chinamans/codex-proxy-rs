<script setup lang="ts">
import type { SessionProxyPoolMember } from '@/api'
import { ZButton, ZForm, ZFormItem, ZIconButton, ZInput, ZPagination, ZSegmented, ZSelect, ZSwitch, ZTag } from '@codex-proxy/ui'
import { ChevronLeft, ChevronRight, Plus, RefreshCw, Save, Trash2, Undo2 } from '@lucide/vue'
import { useMediaQuery } from '@vueuse/core'
import { computed, ref, useId, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import { useSessionProxyPool } from '../../composables/useSessionProxyPool'
import ForkNumber from './ForkNumber.vue'

const props = defineProps<{ active: boolean }>()
const compactFields = useMediaQuery('(max-width: 639px)')
const { t } = useI18n({ useScope: 'global' })
const { overview, draft, busy, saving, search, page, totalPages, selected, options, hasChanges, limit, loading, error, directoryLoading, directoryError, load, loadDirectory, save, reset, add, remove } = useSessionProxyPool(() => props.active)
const chosen = ref<string>()
const statusId = useId()
const statusExpanded = ref(false)
const statusPage = ref(1)
const statusPageSize = ref(10)
const allMembers = computed(() => draft.value?.memberMode === 'all' && overview.value?.settings.memberMode === 'all'
  ? overview.value.members
  : undefined)
const visibleMembers = computed(() => {
  if (draft.value?.memberMode === 'selected')
    return selected.value
  if (!statusExpanded.value || !allMembers.value)
    return []
  const start = (statusPage.value - 1) * statusPageSize.value
  return allMembers.value.slice(start, start + statusPageSize.value).map(record => ({ id: record.id, record }))
})
watch([
  () => allMembers.value?.length ?? 0,
  statusPageSize,
], ([count, size]) => {
  if (!count)
    statusExpanded.value = false
  statusPage.value = Math.min(statusPage.value, Math.max(1, Math.ceil(count / size)))
})
const modes = computed(() => [
  {
    label: t('forkSettings.pool.accountFirst'),
    value: 'account_first',
  },
  {
    label: t('forkSettings.pool.sessionFirst'),
    value: 'session_first',
  },
])
const memberModes = computed(() => [
  {
    label: t('forkSettings.pool.allProxies'),
    value: 'all',
  },
  {
    label: t('forkSettings.pool.manualSelection'),
    value: 'selected',
  },
])
function health(row?: SessionProxyPoolMember) {
  if (!row)
    return t('forkSettings.pool.unknown')
  if (!row.enabled)
    return t('forkSettings.pool.disabled')
  if (row.lastTestSuccess === null)
    return t('forkSettings.pool.untested')
  if (!row.lastTestSuccess)
    return t('forkSettings.pool.failed')
  return row.lastTestLatencyMs === null
    ? t('forkSettings.pool.passed')
    : t('forkSettings.pool.latency', { ms: row.lastTestLatencyMs })
}
const choices = computed(() => options.value.map(row => ({ label: `${row.name} · ${health(row)}`, value: row.id })))
watch(choices, (rows) => {
  if (!rows.some(row => row.value === chosen.value))
    chosen.value = undefined
})
function addChosen() {
  if (chosen.value)
    add(chosen.value)
  chosen.value = undefined
}
defineExpose({ hasChanges })
</script>

<template>
  <section :aria-label="t('forkSettings.pool.title')" class="min-w-0 pr-[var(--sidebar-inset-right,0px)] pl-[var(--sidebar-inset-left,0px)]">
    <div class="flex flex-wrap items-center justify-between gap-3">
      <h2 class="text-z-base font-semibold">
        {{ t('forkSettings.pool.title') }}
      </h2>
      <div class="flex items-center gap-2">
        <ZIconButton :aria-label="t('forkSettings.refresh')" :title="t('forkSettings.refresh')" :loading="loading" :disabled="busy || hasChanges" @click="load">
          <RefreshCw class="size-4" />
        </ZIconButton>
        <ZIconButton :aria-label="t('forkSettings.undo')" :title="t('forkSettings.undo')" :disabled="busy || !hasChanges" @click="reset">
          <Undo2 class="size-4" />
        </ZIconButton>
        <ZButton type="primary" :disabled="busy || !hasChanges" :loading="saving" @click="save">
          <template #icon>
            <Save class="size-4" />
          </template>{{ t('forkSettings.pool.save') }}
        </ZButton>
      </div>
    </div>
    <p v-if="error" class="mt-3 text-z-error" role="alert">
      {{ error }}
    </p>
    <p v-if="loading && !draft" class="mt-4 text-z-text-secondary" role="status">
      {{ t('forkSettings.loading') }}
    </p>
    <template v-if="draft">
      <ZForm :model="draft" :label-position="compactFields ? 'left' : 'top'" label-width="clamp(4rem, 24%, 7rem)" class="mt-4 max-w-6xl gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <ZFormItem :label="t('forkSettings.pool.title')">
          <ZSwitch v-model="draft.enabled" :disabled="busy" :label="t('forkSettings.enable')" />
        </ZFormItem>
        <ZFormItem :label="t('forkSettings.pool.strategy')">
          <ZSegmented v-model="draft.bindingStrategy" :disabled="busy" :aria-label="t('forkSettings.pool.strategy')" :options="modes" />
        </ZFormItem>
        <ForkNumber v-model="draft.maxSessionsPerProxy" :disabled="busy" :label="t('forkSettings.pool.cap')" :min="1" :max="10000" />
        <ForkNumber v-model="draft.idleTtlMinutes" :disabled="busy" :label="t('forkSettings.pool.idle')" :min="1" :max="10080" :unit="t('forkSettings.pool.minutes')" />
      </ZForm>
      <p class="mt-2 text-z-sm text-z-text-secondary">
        {{ draft.bindingStrategy === 'account_first' ? t('forkSettings.pool.accountHint') : t('forkSettings.pool.sessionHint') }}
      </p>
      <p class="mt-1 text-z-sm text-z-text-secondary">
        {{ t('forkSettings.pool.allocationHint') }}
      </p>
      <p class="mt-1 text-z-sm text-z-text-secondary">
        {{ t('forkSettings.pool.leaseHint') }}
      </p>
      <h3 class="mt-5 text-z-sm font-semibold">
        {{ t('forkSettings.pool.members') }}
        <span v-if="draft.memberMode === 'selected'" class="text-z-text-secondary">{{ selected.length }} / {{ limit }}</span>
        <span v-else-if="allMembers" class="text-z-text-secondary">{{ allMembers.length }}</span>
      </h3>
      <ZSegmented v-model="draft.memberMode" :disabled="busy" :aria-label="t('forkSettings.pool.members')" :options="memberModes" class="mt-2" />
      <template v-if="draft.memberMode === 'all'">
        <p class="mt-2 text-z-sm text-z-text-secondary">
          {{ t('forkSettings.pool.allHint') }}
        </p>
        <ZButton v-if="allMembers?.length" size="small" variant="text" :aria-expanded="statusExpanded" :aria-controls="statusExpanded ? statusId : undefined" class="mt-2" @click="statusExpanded = !statusExpanded">
          <template #icon>
            <ChevronRight class="size-4 transition-transform motion-reduce:transition-none" :class="{ 'rotate-90': statusExpanded }" />
          </template>{{ t('forkSettings.pool.memberStatus') }}
        </ZButton>
      </template>
      <template v-else>
        <div class="mt-2 flex max-w-6xl flex-wrap items-center gap-2">
          <ZInput v-model="search" :aria-label="t('forkSettings.pool.search')" :placeholder="t('forkSettings.pool.search')" :disabled="busy" class="w-full sm:w-48" />
          <ZSelect v-model="chosen" :aria-label="t('forkSettings.pool.choose')" :placeholder="t('forkSettings.pool.choose')" :options="choices" :disabled="busy || directoryLoading || !choices.length" class="w-full sm:w-64" />
          <ZIconButton :aria-label="t('forkSettings.pool.add')" :title="t('forkSettings.pool.add')" :disabled="busy || !chosen || selected.length >= limit" @click="addChosen">
            <Plus class="size-4" />
          </ZIconButton>
          <template v-if="totalPages > 1">
            <ZIconButton :aria-label="t('forkSettings.pool.prev')" :disabled="directoryLoading || busy || page <= 1" @click="page--">
              <ChevronLeft class="size-4" />
            </ZIconButton>
            <span class="text-z-sm text-z-text-secondary">{{ page }} / {{ totalPages }}</span>
            <ZIconButton :aria-label="t('forkSettings.pool.next')" :disabled="directoryLoading || busy || page >= totalPages" @click="page++">
              <ChevronRight class="size-4" />
            </ZIconButton>
          </template>
        </div>
        <p v-if="directoryError" class="mt-2 text-z-error" role="alert">
          {{ directoryError }} <ZButton :disabled="directoryLoading" @click="loadDirectory">
            {{ t('forkSettings.retry') }}
          </ZButton>
        </p>
        <p v-else-if="!directoryLoading && !choices.length" class="mt-2 text-z-sm text-z-text-secondary">
          {{ t('forkSettings.pool.noCandidates') }}
        </p>
        <p v-if="!selected.length" class="mt-3 text-z-sm text-z-text-secondary">
          {{ t('forkSettings.pool.empty') }}
        </p>
      </template>
      <ul v-if="visibleMembers.length" :id="allMembers ? statusId : undefined" class="mt-3 grid max-w-3xl gap-2">
        <li v-for="item in visibleMembers" :key="item.id" class="flex min-w-0 flex-wrap items-center gap-2">
          <div class="min-w-0 flex-1 break-all text-z-sm">
            <span>{{ item.record?.name ?? item.id }}</span>
            <div v-if="item.record?.lastTestAtDisplay" class="text-z-xs text-z-text-secondary">
              {{ t('proxies.fields.testTime') }} <time :datetime="item.record.lastTestAt ?? undefined">{{ item.record.lastTestAtDisplay }}</time>
            </div>
          </div>
          <ZTag :type="item.record?.enabled && item.record?.lastTestSuccess ? 'success' : 'warning'">
            {{ health(item.record) }}
          </ZTag>
          <span class="text-z-sm text-z-text-secondary">{{ t('forkSettings.pool.used') }} {{ overview?.occupancy?.[item.id] ?? '—' }} / {{ draft.maxSessionsPerProxy }}</span>
          <ZIconButton v-if="draft.memberMode === 'selected'" :aria-label="t('forkSettings.pool.remove', { name: item.record?.name ?? item.id })" :disabled="busy" @click="remove(item.id)">
            <Trash2 class="size-4" />
          </ZIconButton>
        </li>
      </ul>
      <ZPagination v-if="allMembers && statusExpanded" v-model:current-page="statusPage" v-model:page-size="statusPageSize" :total="allMembers.length" :page-sizes="[10, 20]" hide-on-single-page class="max-w-3xl" />
    </template>
  </section>
</template>
