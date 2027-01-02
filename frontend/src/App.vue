<script setup lang="ts">
import { computed } from 'vue'
import { useRoute } from 'vue-router'
import zhCn from 'element-plus/es/locale/lang/zh-cn'
import AppLayout from '@/layouts/AppLayout.vue'
import StatePanel from '@/components/common/StatePanel.vue'
import { useSessionStore } from '@/stores/session'

const route = useRoute()
const session = useSessionStore()
const bare = computed(() => route.meta.bare === true)
const reload = () => window.location.reload()
</script>

<template>
  <el-config-provider :locale="zhCn">
    <main v-if="session.blocked" class="blocked">
      <StatePanel icon="lock" title="不能用这个地址打开后台" :text="session.blocked" error>
        <el-button type="primary" @click="reload">重试</el-button>
      </StatePanel>
    </main>
    <component :is="bare ? 'div' : AppLayout" v-else>
      <RouterView v-slot="{ Component }">
        <Transition name="page" mode="out-in">
          <!-- 远程榜单取一次较慢，切走再回来时保留已加载的内容 -->
          <KeepAlive include="WaterfallView">
            <component :is="Component" />
          </KeepAlive>
        </Transition>
      </RouterView>
    </component>
  </el-config-provider>
</template>

<style scoped>
.blocked { display: grid; place-items: center; min-height: 100vh; min-height: 100dvh; }
</style>
