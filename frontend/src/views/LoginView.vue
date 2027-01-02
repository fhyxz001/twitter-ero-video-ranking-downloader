<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import type { AxiosError } from 'axios'
import { errorText } from '@/api'
import { safeNext } from '@/router'
import { useSessionStore } from '@/stores/session'
import AppIcon from '@/components/AppIcon.vue'
import markUrl from '@/mark.svg'

const route = useRoute()
const router = useRouter()
const session = useSessionStore()

const password = ref('')
const shown = ref(false)
const busy = ref(false)
const error = ref('')
const shaking = ref(false)
const waitSeconds = ref(0)
const input = ref<HTMLInputElement | null>(null)
let timer: number | null = null

const canSubmit = computed(() => Boolean(password.value) && !busy.value && waitSeconds.value === 0)

const waitText = computed(() => (waitSeconds.value >= 60 ? `${Math.ceil(waitSeconds.value / 60)} 分钟` : `${waitSeconds.value} 秒`))

function startWait(seconds: number) {
  waitSeconds.value = Math.ceil(seconds)
  if (timer !== null) window.clearInterval(timer)
  timer = window.setInterval(() => {
    waitSeconds.value -= 1
    if (waitSeconds.value <= 0 && timer !== null) {
      window.clearInterval(timer)
      timer = null
      error.value = ''
    }
  }, 1000)
}

async function submit() {
  if (!canSubmit.value) return
  busy.value = true
  error.value = ''
  try {
    await session.login(password.value)
    await router.replace(safeNext(route.query.next))
  } catch (e) {
    const response = (e as AxiosError<{ retry_after?: number }>).response
    error.value = errorText(e, '登录失败，请重试')
    if (response?.status === 429) startWait(response.data?.retry_after || 30)
    shaking.value = true
    busy.value = false
    await nextTick()
    input.value?.select()
  } finally {
    busy.value = false
  }
}

onMounted(() => input.value?.focus())
onBeforeUnmount(() => {
  if (timer !== null) window.clearInterval(timer)
})
</script>

<template>
  <main class="login">
    <div class="glow" aria-hidden="true" />
    <form class="card" :class="{ 'is-shaking': shaking }" @submit.prevent="submit" @animationend.self="shaking = false">
      <img :src="markUrl" width="64" height="64" alt="" />
      <h1>视频下载器</h1>
      <p>输入后台密码继续</p>
      <!-- 让密码管理器知道这是哪个账号 -->
      <input class="sr-only" type="text" name="username" autocomplete="username" value="admin" readonly tabindex="-1" aria-hidden="true" />
      <div class="field">
        <input
          ref="input"
          v-model="password"
          :type="shown ? 'text' : 'password'"
          name="password"
          autocomplete="current-password"
          placeholder="密码"
          aria-label="密码"
          :aria-invalid="Boolean(error)"
          aria-describedby="login-error"
        />
        <button type="button" class="icon-btn" :aria-label="shown ? '隐藏密码' : '显示密码'" :aria-pressed="shown" @click="shown = !shown">
          <AppIcon :name="shown ? 'eye-off' : 'eye'" :size="18" />
        </button>
      </div>
      <div id="login-error" class="error" role="alert">{{ error }}</div>
      <button type="submit" class="submit" :disabled="!canSubmit">
        <AppIcon v-if="busy" name="loader" :size="18" class="spin" />
        {{ waitSeconds > 0 ? `${waitText}后再试` : busy ? '登录中' : '登录' }}
      </button>
    </form>
  </main>
</template>

<style scoped>
.login { position: relative; display: grid; place-items: center; min-height: 100vh; min-height: 100dvh; padding: 24px; overflow: hidden; }
.glow {
  position: absolute;
  inset: -20%;
  background: radial-gradient(38% 44% at 32% 38%, rgba(37, 244, 238, .2), transparent 70%),
    radial-gradient(40% 46% at 68% 60%, rgba(254, 44, 85, .26), transparent 70%);
  filter: blur(30px);
  animation: drift 12s ease-in-out infinite alternate;
}
@keyframes drift { from { transform: translate(-3%, 2%) scale(1); } to { transform: translate(4%, -3%) scale(1.12); } }
.card { position: relative; display: grid; justify-items: center; width: min(360px, 100%); animation: dy-rise .6s var(--dy-ease) backwards; }
.card.is-shaking { animation: shake .42s ease; }
@keyframes shake { 20%, 60% { transform: translateX(-9px); } 40%, 80% { transform: translateX(9px); } }
h1 { margin: 14px 0 0; font-size: 26px; font-weight: 800; letter-spacing: .01em; }
p { margin: 4px 0 26px; color: var(--dy-text-2); font-size: 14px; }
.field { display: flex; align-items: center; width: 100%; height: 52px; padding-right: 8px; border: 1px solid var(--dy-line-strong); border-radius: 14px; background: rgba(22, 22, 26, .82); transition: border-color .2s; }
.field:focus-within { border-color: #fff; }
.field input { flex: 1; min-width: 0; height: 100%; padding: 0 18px; border: 0; outline: none; background: none; color: #fff; font-family: inherit; font-size: 16px; }
.field input::placeholder { color: var(--dy-text-3); }
.error { min-height: 34px; padding-top: 8px; font-size: 13px; color: var(--dy-red-ink); text-align: center; }
.submit {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 8px;
  width: 100%;
  height: 50px;
  border: 0;
  border-radius: 14px;
  background: var(--dy-red-solid);
  color: #fff;
  font-family: inherit;
  font-size: 17px;
  font-weight: 700;
  cursor: pointer;
  transition: background-color .2s, opacity .2s, transform .24s var(--dy-ease);
}
.submit:hover:not(:disabled) { background: var(--dy-red); }
.submit:active:not(:disabled) { transform: scale(.97); }
.submit:disabled { opacity: .45; cursor: default; }
</style>
