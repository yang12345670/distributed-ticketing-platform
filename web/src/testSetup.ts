import { beforeEach, afterEach, vi } from 'vitest'
import '@testing-library/jest-dom/vitest'
import { cleanup } from '@testing-library/react'
import { resetSession } from './api'

// Use jsdom storage even when Node provides its own localStorage global.
beforeEach(() => {
  vi.stubGlobal('localStorage', (globalThis as unknown as {jsdom: {window: Window}}).jsdom.window.localStorage)
})

afterEach(() => {
  cleanup()
  resetSession()
  vi.unstubAllGlobals()
  vi.useRealTimers()
})

// jsdom does not yet implement the native dialog lifecycle.
HTMLDialogElement.prototype.showModal ??= function () { this.open = true }
HTMLDialogElement.prototype.close ??= function () {
  this.open = false
  this.dispatchEvent(new Event('close'))
}
