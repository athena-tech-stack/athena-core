import { describe, expect, it, vi } from 'vitest'
import sceneSource from '@athena/inspector-assets/lib/scene.js?raw'

function sceneHarness() {
  let nextFrame = () => {}
  let lost = false
  const Scene = new Function('requestAnimationFrame', 'cancelAnimationFrame', `${sceneSource}; return AthenaScene;`)(
    (callback: () => void) => { nextFrame = callback; return 1 }, vi.fn(),
  )
  const scene = Object.create(Scene.prototype)
  const render = vi.fn()
  const update = vi.fn()
  Object.assign(scene, {
    renderer: { getContext: () => ({ isContextLost: () => lost }), render },
    controls: { update: vi.fn() },
    clock: { getDelta: () => 0.016, getElapsedTime: () => 1 },
    _frameCallbacks: [update],
    _running: false,
  })
  return { scene, render, update, frame: () => nextFrame(), lose: () => { lost = true }, restore: () => { lost = false } }
}

describe('inspector scene context loss', () => {
  it('pauses frame work until the GPU context is available again', () => {
    const h = sceneHarness()
    h.lose()
    h.scene.start()
    expect(h.update).not.toHaveBeenCalled()
    expect(h.render).not.toHaveBeenCalled()
    h.restore()
    h.frame()
    expect(h.update).toHaveBeenCalledOnce()
    expect(h.render).toHaveBeenCalledOnce()
    h.scene.stop()
  })

  it('survives context loss during shader creation before the loss event arrives', () => {
    const h = sceneHarness()
    h.render.mockImplementationOnce(() => {
      h.lose()
      throw new TypeError('shaderSource requires a WebGLShader')
    })
    expect(() => h.scene.start()).not.toThrow()
    h.frame()
    expect(h.render).toHaveBeenCalledOnce()
    h.restore()
    h.frame()
    expect(h.render).toHaveBeenCalledTimes(2)
    h.scene.stop()
  })

  it('still exposes rendering errors when the GPU context is healthy', () => {
    const h = sceneHarness()
    h.render.mockImplementation(() => { throw new Error('invalid shader') })
    expect(() => h.scene.start()).toThrow('invalid shader')
    h.scene.stop()
  })
})
