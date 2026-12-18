import { describe, expect, it } from 'vitest'

import {
  attachmentDisplay,
  attachmentIdentityKey,
  buildNodeAttachment,
  buildRunNodeAttachment,
  messageAttachmentInput,
} from '../attachments'

describe('attachments helpers', () => {
  it('submits identities and authored content without display metadata', () => {
    const runNode = buildRunNodeAttachment(
      { id: 'train', label: 'cached', block_key: 'blocks/train.py:train' },
      { runId: 'run-id', status: 'running' },
    )!
    expect(messageAttachmentInput(runNode)).toEqual({ runNode: { runId: 'run-id', nodeId: 'train' } })
    expect(attachmentIdentityKey(runNode)).not.toBe(attachmentIdentityKey({ ...runNode, runId: 'another-run' }))
    expect(messageAttachmentInput({
      type: 'run', runId: 'run-id', runName: 'cached', runNumber: 1,
      status: 'succeeded', nodeCount: 8, errorMessage: 'stale',
    })).toEqual({ run: { runId: 'run-id' } })
    expect(messageAttachmentInput({
      type: 'artifact', artifactId: 'artifact-id', artifactName: 'cached',
      contentHash: 'stale', sizeBytes: 42, nodeId: null, runId: null,
    })).toEqual({ artifact: { artifactId: 'artifact-id' } })
    expect(messageAttachmentInput({
      type: 'workflow', attachmentId: 'repo-id', workflowKey: 'workflow-key',
      workflowName: 'cached', nodeCount: 8,
    })).toEqual({ workflow: { attachmentId: 'repo-id', workflowKey: 'workflow-key' } })
    expect(messageAttachmentInput({
      type: 'node', attachmentId: 'repo-id', workflowKey: 'workflow-key',
      nodeId: 'node-id', label: 'cached', blockKey: 'stale', status: 'succeeded',
    })).toEqual({ node: { attachmentId: 'repo-id', workflowKey: 'workflow-key', nodeId: 'node-id' } })
    expect(messageAttachmentInput({
      type: 'pasted_content', content: '🦉\nbody', preview: 'stale', lineCount: 99, charCount: 99,
    })).toEqual({ pastedContent: { content: '🦉\nbody' } })
  })

  it('keeps run attachment display focused on identity rather than status', () => {
    expect(attachmentDisplay({
      type: 'run',
      runId: 'run-1',
      runName: 'flat-config-baseline',
      runNumber: 1,
      status: 'succeeded',
      nodeCount: 3,
    })).toEqual({
      kind: 'run',
      primary: 'flat-config-baseline',
    })
  })

  it('uses exact pasted content and repository attachment identity', () => {
    expect(attachmentIdentityKey({
      type: 'pasted_content',
      content: 'same preview, first body',
      preview: 'same preview',
      charCount: 24,
      lineCount: 1,
    })).not.toBe(attachmentIdentityKey({
      type: 'pasted_content',
      content: 'same preview, other body',
      preview: 'same preview',
      charCount: 24,
      lineCount: 1,
    }))

    expect(attachmentIdentityKey({
      type: 'workflow',
      attachmentId: 'attachment-1',
      workflowKey: 'workflow',
      workflowName: 'Workflow',
      nodeCount: 1,
    })).not.toBe(attachmentIdentityKey({
      type: 'workflow',
      attachmentId: 'attachment-2',
      workflowKey: 'workflow',
      workflowName: 'Workflow',
      nodeCount: 1,
    }))
  })

  it('keeps node identity, display label, and block identity distinct', () => {
    expect(
      buildNodeAttachment(
        {
          id: 'train_2',
          label: 'TrainVAE',
          block_key: 'blocks/train.py:train',
        },
        {
          attachmentId: '11111111-1111-4111-8111-111111111111',
          workflowKey: 'workflows/train.py:train',
        },
      ),
    ).toEqual({
      type: 'node',
      attachmentId: '11111111-1111-4111-8111-111111111111',
      workflowKey: 'workflows/train.py:train',
      nodeId: 'train_2',
      label: 'TrainVAE',
      blockKey: 'blocks/train.py:train',
    })

    expect(
      buildNodeAttachment(
        {
          id: 'sweep',
          label: 'Training sweep',
          block_key: null,
        },
        {
          attachmentId: '11111111-1111-4111-8111-111111111111',
          workflowKey: 'workflows/train.py:train',
        },
      ),
    ).toEqual({
      type: 'node',
      attachmentId: '11111111-1111-4111-8111-111111111111',
      workflowKey: 'workflows/train.py:train',
      nodeId: 'sweep',
      label: 'Training sweep',
      blockKey: null,
    })
  })
})
