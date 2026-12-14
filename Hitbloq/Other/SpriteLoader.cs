using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using IPA.Loader;
using IPA.Utilities.Async;
using SiraUtil.Web;
using SiraUtil.Zenject;
using UnityEngine;

namespace Hitbloq.Other
{
	internal class SpriteLoader
	{
		private static readonly ConcurrentDictionary<string, Sprite> CachedSprites = new ConcurrentDictionary<string, Sprite>();
		private static readonly ConcurrentDictionary<string, Task<Sprite>> InFlightSprites = new ConcurrentDictionary<string, Task<Sprite>>();
		private readonly PluginMetadata _pluginMetadata;
		private readonly object _queueLock;
		private readonly IHttpService _siraHttpService;
		private readonly Queue<QueuedSprite> _spriteQueue;
		private bool _queueRunning;

		public SpriteLoader(UBinder<Plugin, PluginMetadata> pluginMetadata, IHttpService siraHttpService)
		{
			_pluginMetadata = pluginMetadata.Value;
			_siraHttpService = siraHttpService;
			_spriteQueue = new Queue<QueuedSprite>();
			_queueLock = new object();
		}

		public async Task FetchSpriteFromResourcesAsync(string spriteURL, Action<Sprite> onCompletion, CancellationToken cancellationToken = default)
		{
			if (CachedSprites.TryGetValue(spriteURL, out var cachedSprite))
			{
				await InvokeCompletionAsync(onCompletion, cachedSprite, cancellationToken).ConfigureAwait(false);
				return;
			}

			try
			{
				using var mrs = _pluginMetadata.Assembly.GetManifestResourceStream(spriteURL);
				using var ms = new MemoryStream();
				if (mrs != null)
				{
					await mrs.CopyToAsync(ms);
				}

				if (!cancellationToken.IsCancellationRequested)
				{
					var sprite = await QueueLoadSpriteAsync(spriteURL, ms.ToArray());
					await InvokeCompletionAsync(onCompletion, sprite, cancellationToken).ConfigureAwait(false);
				}
			}
			catch (Exception)
			{
				await InvokeCompletionAsync(onCompletion, BeatSaberMarkupLanguage.Utilities.ImageResources.BlankSprite, cancellationToken).ConfigureAwait(false);
			}
		}

		public async Task DownloadSpriteAsync(string spriteURL, Action<Sprite> onCompletion, CancellationToken cancellationToken = default)
		{
			if (CachedSprites.TryGetValue(spriteURL, out var cachedSprite))
			{
				await InvokeCompletionAsync(onCompletion, cachedSprite, cancellationToken).ConfigureAwait(false);
				return;
			}

			try
			{
				var spriteTask = InFlightSprites.GetOrAdd(spriteURL, DownloadAndLoadSpriteAsync);
				var sprite = await spriteTask.ConfigureAwait(false);
				await InvokeCompletionAsync(onCompletion, sprite, cancellationToken).ConfigureAwait(false);
			}
			catch (Exception e)
			{
				Plugin.Log.Warn($"Failed to download sprite {spriteURL}: {e.Message}");
				await InvokeCompletionAsync(onCompletion, BeatSaberMarkupLanguage.Utilities.ImageResources.BlankSprite, cancellationToken).ConfigureAwait(false);
			}
		}

		public bool TryGetCachedSprite(string spriteURL, out Sprite sprite)
		{
			return CachedSprites.TryGetValue(spriteURL, out sprite);
		}

		private async Task<Sprite> DownloadAndLoadSpriteAsync(string spriteURL)
		{
			try
			{
				var webResponse = await _siraHttpService.GetAsync(spriteURL, cancellationToken: CancellationToken.None).ConfigureAwait(false);
				if (!webResponse.Successful)
				{
					Plugin.Log.Warn($"Failed to download sprite {spriteURL}: HTTP {webResponse.Code}");
					return BeatSaberMarkupLanguage.Utilities.ImageResources.BlankSprite;
				}

				var imageBytes = await webResponse.ReadAsByteArrayAsync();
				return await QueueLoadSpriteAsync(spriteURL, imageBytes).ConfigureAwait(false);
			}
			finally
			{
				InFlightSprites.TryRemove(spriteURL, out _);
			}
		}

		private static async Task InvokeCompletionAsync(Action<Sprite> onCompletion, Sprite sprite, CancellationToken cancellationToken)
		{
			if (cancellationToken.IsCancellationRequested)
			{
				return;
			}

			await SiraUtil.Extras.Utilities.PauseChamp.ConfigureAwait(false);

			if (cancellationToken.IsCancellationRequested)
			{
				return;
			}

			await UnityMainThreadTaskScheduler.Factory.StartNew(() =>
			{
				if (!cancellationToken.IsCancellationRequested)
				{
					onCompletion?.Invoke(sprite);
				}
			}).ConfigureAwait(false);
		}

		private Task<Sprite> QueueLoadSpriteAsync(string key, byte[] imageBytes)
		{
			if (CachedSprites.TryGetValue(key, out var cachedSprite))
			{
				return Task.FromResult(cachedSprite);
			}

			var taskCompletionSource = new TaskCompletionSource<Sprite>();
			var shouldStartProcessing = false;
			lock (_queueLock)
			{
				_spriteQueue.Enqueue(new QueuedSprite(key, imageBytes, taskCompletionSource));
				if (!_queueRunning)
				{
					_queueRunning = true;
					shouldStartProcessing = true;
				}
			}

			if (shouldStartProcessing)
			{
				// Runs on Unity's main thread through BSIPA's scheduler instead of the game's ICoroutineStarter.
				// A coroutine that never started left the running flag stuck and hung every later image load.
				_ = UnityMainThreadTaskScheduler.Factory.StartNew(ProcessSpriteQueueAsync).Unwrap();
			}

			return taskCompletionSource.Task;
		}

		private async Task ProcessSpriteQueueAsync()
		{
			while (true)
			{
				QueuedSprite queuedSprite;
				lock (_queueLock)
				{
					if (_spriteQueue.Count == 0)
					{
						_queueRunning = false;
						return;
					}

					queuedSprite = _spriteQueue.Dequeue();
				}

				try
				{
					if (CachedSprites.TryGetValue(queuedSprite.Key, out var cachedSprite))
					{
						queuedSprite.Completion.TrySetResult(cachedSprite);
						continue;
					}

#if HITBLOQ_BS_1_29_1
					var sprite = BeatSaberMarkupLanguage.Utilities.LoadSpriteRaw(queuedSprite.ImageBytes);
					await Task.Yield();
#else
					var sprite = await BeatSaberMarkupLanguage.Utilities.LoadSpriteAsync(queuedSprite.ImageBytes);
#endif
					sprite.texture.wrapMode = TextureWrapMode.Clamp;
					CachedSprites.TryAdd(queuedSprite.Key, sprite);
					queuedSprite.Completion.TrySetResult(sprite);
				}
				catch (Exception e)
				{
					Plugin.Log.Warn($"Failed to load sprite {queuedSprite.Key}: {e.Message}");
					queuedSprite.Completion.TrySetResult(BeatSaberMarkupLanguage.Utilities.ImageResources.BlankSprite);
				}
			}
		}

		private readonly struct QueuedSprite
		{
			public readonly string Key;
			public readonly byte[] ImageBytes;
			public readonly TaskCompletionSource<Sprite> Completion;

			public QueuedSprite(string key, byte[] imageBytes, TaskCompletionSource<Sprite> completion)
			{
				Key = key;
				ImageBytes = imageBytes;
				Completion = completion;
			}
		}
	}
}
