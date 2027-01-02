<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { errorText } from '@/api'
import { useSessionStore } from '@/stores/session'

const MIN_LENGTH = 6

const open = defineModel<boolean>({ required: true })
const session = useSessionStore()

const current = ref('')
const next = ref('')
const repeat = ref('')
const busy = ref(false)
const error = ref('')

const problem = computed(() => {
  if (next.value && next.value.length < MIN_LENGTH) return `密码至少 ${MIN_LENGTH} 位`
  if (repeat.value && repeat.value !== next.value) return '两次输入的密码不一致'
  return ''
})
const canSave = computed(
  () =>
    !busy.value &&
    next.value.length >= MIN_LENGTH &&
    repeat.value === next.value &&
    (!session.passwordSet || Boolean(current.value))
)

watch(open, () => {
  current.value = next.value = repeat.value = error.value = ''
})
watch([current, next, repeat], () => {
  error.value = ''
})

async function apply(value: string, message: string) {
  busy.value = true
  error.value = ''
  try {
    await session.setPassword(current.value, value)
    open.value = false
    ElMessage.success(message)
  } catch (e) {
    error.value = errorText(e, '保存失败，请重试')
  } finally {
    busy.value = false
  }
}

function save() {
  if (canSave.value) apply(next.value, session.passwordSet ? '密码已修改，其他设备需要重新登录' : '密码已设置')
}

async function remove() {
  if (!current.value) {
    error.value = '取消密码需要先输入当前密码'
    return
  }
  try {
    await ElMessageBox.confirm('取消后，局域网内任何人都能打开后台。', '取消后台密码？', {
      confirmButtonText: '取消密码',
      cancelButtonText: '保留',
    })
  } catch {
    return
  }
  apply('', '后台密码已取消')
}
</script>

<template>
  <el-dialog v-model="open" :title="session.passwordSet ? '修改后台密码' : '设置后台密码'" width="min(420px, 94vw)" align-center append-to-body>
    <p class="intro">设置后，打开后台需要先登录。手机 App 用配对码连接，不受影响。</p>
    <form id="password-form" @submit.prevent="save">
      <input class="sr-only" type="text" name="username" autocomplete="username" value="admin" readonly tabindex="-1" aria-hidden="true" />
      <label v-if="session.passwordSet">当前密码<el-input v-model="current" type="password" show-password autocomplete="current-password" /></label>
      <label>新密码<el-input v-model="next" type="password" show-password maxlength="128" autocomplete="new-password" :placeholder="`至少 ${MIN_LENGTH} 位`" /></label>
      <label>再输入一次<el-input v-model="repeat" type="password" show-password maxlength="128" autocomplete="new-password" /></label>
      <p class="error" role="alert">{{ error || problem }}</p>
    </form>
    <template #footer>
      <div class="dialog-footer">
        <el-button v-if="session.passwordSet" type="danger" class="remove" :disabled="busy" @click="remove">取消密码</el-button>
        <el-button type="primary" native-type="submit" form="password-form" :loading="busy" :disabled="!canSave">保存</el-button>
      </div>
    </template>
  </el-dialog>
</template>

<style scoped>
.intro { margin: 0 0 16px; font-size: 14px; line-height: 1.7; color: var(--dy-text-2); }
form { display: grid; gap: 14px; }
label { display: grid; gap: 6px; font-size: 13px; color: var(--dy-text-2); }
.error { min-height: 20px; margin: 0; font-size: 13px; color: var(--dy-red-ink); }
.remove { margin-right: auto; }
</style>
