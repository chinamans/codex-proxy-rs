import type { SessionProxyPoolMember, SessionProxyPoolOverview, SessionProxyPoolSettings } from '@/api'
import { isEqual } from 'es-toolkit'
import { computed, onScopeDispose, ref, shallowRef, watch } from 'vue'
import { getProxies, getSessionProxyPool, saveSessionProxyPool } from '@/api'
import { useRequestState } from '@/composables/useRequestState'
import { t } from '@/i18n'
import { notification } from '@/utils/notification'

const PAGE_SIZE = 20
const MEMBER_LIMIT = 128

export function useSessionProxyPool(active: () => boolean) {
  const overview = shallowRef<SessionProxyPoolOverview | null>(null)
  const draft = ref<SessionProxyPoolSettings | null>(null)
  const saving = ref(false)
  const search = ref('')
  const page = ref(1)
  const totalPages = ref(1)
  const candidates = shallowRef<SessionProxyPoolMember[]>([])
  const labels = shallowRef(new Map<string, SessionProxyPoolMember>())
  const request = useRequestState()
  const directory = useRequestState()
  let disposed = false
  let timer: ReturnType<typeof setTimeout> | undefined
  const busy = computed(() => saving.value || request.loading.value)
  const directoryActive = computed(() => active() && draft.value?.memberMode === 'selected')
  const payload = computed(() => {
    const settings = draft.value
    return settings && {
      ...settings,
      memberIds: settings.memberMode === 'selected'
        ? [...settings.memberIds]
        : [],
    }
  })
  const hasChanges = computed(() => !!payload.value && !!overview.value && !isEqual(payload.value, overview.value.settings))
  const selected = computed(() => (draft.value?.memberIds ?? []).map(id => ({
    id,
    record: labels.value.get(id),
  })))
  const options = computed(() => candidates.value.filter(r => !draft.value?.memberIds.includes(r.id)))

  function remember(rows: SessionProxyPoolMember[]) {
    const ids = new Set(draft.value?.memberIds ?? [])
    const next = new Map([...labels.value].filter(([id]) => ids.has(id)))
    for (const row of rows)
      next.set(row.id, row)
    labels.value = next
  }
  function accept(value: SessionProxyPoolOverview) {
    overview.value = value
    draft.value = structuredClone(value.settings)
    if (value.settings.memberMode === 'selected')
      remember(candidates.value.concat(value.members))
    else
      labels.value = new Map()
  }
  async function load() {
    if (busy.value || hasChanges.value)
      return
    const id = request.start()
    try {
      const value = await getSessionProxyPool({ signal: request.signal, silent: true })
      if (request.isCurrent(id))
        accept(value)
    }
    catch (error) { request.fail(id, error) }
    finally { request.finish(id) }
  }
  async function loadDirectory() {
    if (!directoryActive.value)
      return
    const id = directory.start()
    try {
      const result = await getProxies({
        page: page.value,
        pageSize: PAGE_SIZE,
        search: search.value.trim(),
      }, { signal: directory.signal, silent: true })
      if (!directory.isCurrent(id))
        return
      totalPages.value = Math.max(1, result.page.totalPages)
      const rows = result.items.filter(row => row.enabled && !row.managedIpv6).map(row => ({
        id: row.id,
        name: row.name,
        enabled: row.enabled,
        lastTestAt: row.lastTestAt,
        lastTestAtDisplay: row.lastTestAtDisplay,
        lastTestSuccess: row.lastTest?.success ?? null,
        lastTestLatencyMs: row.lastTest?.latencyMs ?? null,
      }))
      candidates.value = rows
      remember(rows)
    }
    catch (error) { directory.fail(id, error) }
    finally { directory.finish(id) }
  }
  function scheduleDirectory(delay: number) {
    clearTimeout(timer)
    directory.invalidate()
    candidates.value = []
    if (directoryActive.value)
      timer = setTimeout(() => { void loadDirectory() }, delay)
  }
  watch(search, () => {
    page.value = 1
    scheduleDirectory(240)
  })
  watch(page, () => scheduleDirectory(0))
  watch(directoryActive, () => scheduleDirectory(0))
  watch(active, (value) => {
    if (value && !overview.value)
      void load()
  }, { immediate: true })
  function add(id: string) {
    const item = candidates.value.find(row => row.id === id)
    if (!item || !draft.value || busy.value || draft.value.memberIds.length >= MEMBER_LIMIT || draft.value.memberIds.includes(id))
      return
    draft.value.memberIds = [...draft.value.memberIds, id].sort()
    remember(candidates.value)
  }
  function remove(id: string) {
    if (draft.value && !busy.value)
      draft.value.memberIds = draft.value.memberIds.filter(value => value !== id)
  }
  function reset() {
    if (overview.value && !busy.value)
      accept(overview.value)
  }
  async function save() {
    if (!payload.value || busy.value || !hasChanges.value)
      return
    saving.value = true
    try {
      const value = await saveSessionProxyPool(payload.value)
      if (!disposed) {
        accept(value)
        notification.success({
          message: t('forkSettings.pool.saved'),
        })
      }
    }
    catch { /* 请求层负责展示保存失败，保留草稿 */ }
    finally { saving.value = false }
  }
  onScopeDispose(() => {
    disposed = true
    clearTimeout(timer)
  })
  return {
    overview,
    draft,
    busy,
    saving,
    search,
    page,
    totalPages,
    selected,
    options,
    hasChanges,
    limit: MEMBER_LIMIT,
    loading: request.loading,
    error: request.error,
    directoryLoading: directory.loading,
    directoryError: directory.error,
    load,
    loadDirectory,
    save,
    reset,
    add,
    remove,
  }
}
