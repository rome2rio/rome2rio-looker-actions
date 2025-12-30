import * as winston from "winston"
import { Transform } from "stream"
import { HTTP_ERROR } from "../../../error_types/http_errors"
import { getHttpErrorType } from "../../../error_types/utils"
import * as Hub from "../../../hub"
import { Error, errorWith } from "../../../hub/action_response"
const { Storage } = require("@google-cloud/storage")

const FILE_EXTENSION = new RegExp(/(.*)\.(.*)$/)
const LOG_PREFIX = "[Rome2Rio Google Cloud Storage]"

export class GoogleCloudStorageAction extends Hub.Action {

  name = "r2r_google_cloud_storage"
  label = "Rome2Rio Google Cloud Storage"
  iconName = "google/gcs/r2r.svg"
  description = "Write data files to a Google Cloud Storage bucket."
  supportedActionTypes = [Hub.ActionType.Dashboard, Hub.ActionType.Query]
  usesStreaming = true
  requiredFields = []
  params = [
    {
      name: "client_email",
      label: "Client Email",
      required: true,
      sensitive: false,
      description: "Your client email for GCS from https://console.cloud.google.com/apis/credentials",
    }, {
      name: "private_key",
      label: "Private Key",
      required: true,
      sensitive: true,
      description: "Your private key for GCS from https://console.cloud.google.com/apis/credentials",
    }, {
      name: "project_id",
      label: "Project Id",
      required: true,
      sensitive: false,
      description: "The Project Id for your GCS project from https://console.cloud.google.com/apis/credentials",
    },
  ]

  async execute(request: Hub.ActionRequest) {
    const response = new Hub.ActionResponse()

    if (!request.formParams.bucket) {
      const error: Error = errorWith(
        HTTP_ERROR.bad_request,
        `${LOG_PREFIX} needs a GCS bucket specified.`,
      )
      response.success = false
      response.error = error
      response.message = error.message
      response.webhookId = request.webhookId

      winston.error(`${error.message}`, {error, webhookId: request.webhookId})
      return response
    }

    let filename = request.formParams.filename || request.suggestedFilename()

    // If the overwrite formParam exists and it is "no" - ensure a timestamp is appended
    if (request.formParams.overwrite && request.formParams.overwrite === "no") {
      const captures = filename.match(FILE_EXTENSION)
      if (captures && captures.length > 1) {
        filename = captures[1] + `_${Date.now()}.` + captures[2]
      } else {
        filename += `_${Date.now()}`
      }
    }

    if (!filename) {
      const error: Error = errorWith(
        HTTP_ERROR.bad_request,
        `${LOG_PREFIX} request did not contain filename, or invalid filename was provided.`,
      )
      response.success = false
      response.error = error
      response.message = error.message
      response.webhookId = request.webhookId

      winston.error(`${error.message}`, {error, webhookId: request.webhookId})
      return response
    }

    // Validate GCS credentials
    if (!request.params.client_email || !request.params.private_key || !request.params.project_id) {
      const error: Error = errorWith(
        HTTP_ERROR.bad_request,
        `${LOG_PREFIX} Missing required GCS credentials (client_email, private_key, or project_id).`,
      )
      response.success = false
      response.error = error
      response.message = error.message
      response.webhookId = request.webhookId

      winston.error(`${error.message}`, {
        error,
        webhookId: request.webhookId,
        hasClientEmail: !!request.params.client_email,
        hasPrivateKey: !!request.params.private_key,
        hasProjectId: !!request.params.project_id,
      })
      return response
    }

    let gcs
    let file
    let writeStream

    try {
      gcs = this.gcsClientFromRequest(request)
    } catch (e: any) {
      const error: Error = errorWith(
        HTTP_ERROR.bad_request,
        `${LOG_PREFIX} Failed to create GCS client: ${e.message}`,
      )
      response.success = false
      response.error = error
      response.message = error.message
      response.webhookId = request.webhookId

      winston.error(`${error.message}`, {error, webhookId: request.webhookId})
      return response
    }

    try {
      file = gcs.bucket(request.formParams.bucket).file(filename)
      writeStream = file.createWriteStream({
        metadata: {
          contentType: request.attachment?.mime ?? "application/octet-stream",
        },
      })
    } catch (e: any) {
      const error: Error = errorWith(
        HTTP_ERROR.bad_request,
        `${LOG_PREFIX} Failed to create write stream: ${e.message}`,
      )
      response.success = false
      response.error = error
      response.message = error.message
      response.webhookId = request.webhookId

      winston.error(`${error.message}`, {
        error,
        webhookId: request.webhookId,
        bucket: request.formParams.bucket,
        filename,
      })
      return response
    }

    // Check if request has streaming data or attachment
    const hasDownloadUrl = !!request.scheduledPlan?.downloadUrl
    const hasAttachment = !!(request.attachment && request.attachment.dataBuffer)

    winston.info(`${LOG_PREFIX} Starting upload`, {
      webhookId: request.webhookId,
      bucket: request.formParams.bucket,
      filename,
      hasDownloadUrl,
      hasAttachment,
      contentType: request.attachment?.mime ?? "application/octet-stream",
    })

    try {
      await request.stream(async (readable) => {
        if (!readable) {
          throw new Error("Readable stream is null or undefined")
        }

        return new Promise<any>((resolve, reject) => {
          let hasError = false
          let bytesReceived = 0

          // Create a pass-through stream to validate and monitor data chunks
          const validationStream = new Transform({
            transform(chunk: any, encoding: string, callback: Function) {
              try {
                // Ensure chunk is a Buffer
                if (!chunk) {
                  winston.error(`${LOG_PREFIX} Received null/undefined chunk`, {
                    webhookId: request.webhookId,
                  })
                  callback(new Error("Received null or undefined chunk"))
                  return
                }

                // Convert to Buffer if needed
                let buffer: Buffer
                if (Buffer.isBuffer(chunk)) {
                  buffer = chunk
                } else if (typeof chunk === "string") {
                  buffer = Buffer.from(chunk, encoding as BufferEncoding)
                } else if (chunk.length !== undefined) {
                  buffer = Buffer.from(chunk)
                } else {
                  winston.error(`${LOG_PREFIX} Received invalid chunk type`, {
                    webhookId: request.webhookId,
                    chunkType: typeof chunk,
                  })
                  callback(new Error(`Invalid chunk type: ${typeof chunk}`))
                  return
                }

                bytesReceived += buffer.length
                callback(null, buffer)
              } catch (err: any) {
                winston.error(`${LOG_PREFIX} Error processing chunk: ${err.message}`, {
                  error: err,
                  webhookId: request.webhookId,
                })
                callback(err)
              }
            },
          })

          readable
            .on("error", (error: any) => {
              hasError = true
              winston.error(`${LOG_PREFIX} Readable stream error: ${error.message}`, {
                error,
                webhookId: request.webhookId,
                bytesReceived,
              })
              validationStream.destroy()
              if (writeStream && !writeStream.destroyed) {
                writeStream.destroy()
              }
              reject(error)
            })
            .pipe(validationStream)
            .on("error", (error: any) => {
              if (!hasError) {
                hasError = true
                winston.error(`${LOG_PREFIX} Validation stream error: ${error.message}`, {
                  error,
                  webhookId: request.webhookId,
                  bytesReceived,
                })
                if (writeStream && !writeStream.destroyed) {
                  writeStream.destroy()
                }
                reject(error)
              }
            })
            .pipe(writeStream)
            .on("error", (error: any) => {
              if (!hasError) {
                hasError = true
                winston.error(`${LOG_PREFIX} Write stream error: ${error.message}`, {
                  error,
                  errorStack: error.stack,
                  webhookId: request.webhookId,
                  bytesReceived,
                })
                if (writeStream && !writeStream.destroyed) {
                  writeStream.destroy()
                }
                reject(error)
              }
            })
            .on("finish", () => {
              winston.info(`${LOG_PREFIX} Upload completed successfully`, {
                webhookId: request.webhookId,
                bucket: request.formParams.bucket,
                filename,
                bytesUploaded: bytesReceived,
              })
              resolve(undefined)
            })
        })
      })
      return new Hub.ActionResponse({ success: true })
    } catch (e: any) {
      const errorType = getHttpErrorType(e, this.name)
      const errorMessage = e?.message || String(e) || "Unknown error"

      const error: Error = errorWith(
        errorType,
        `${LOG_PREFIX} ${errorMessage}`,
      )

      response.success = false
      response.error = error
      response.message = error.message
      response.webhookId = request.webhookId

      winston.error(
        `${LOG_PREFIX} Error uploading file. Error: ${error.message}`, {
          error,
          errorStack: e?.stack,
          webhookId: request.webhookId,
          bucket: request.formParams.bucket,
          filename,
        })
      return response
    }

  }

  async form(request: Hub.ActionRequest) {
    const form = new Hub.ActionForm()
    const gcs = this.gcsClientFromRequest(request)
    let results: any

    try {
      results = await gcs.getBuckets()
    } catch (e: any) {
      form.error = `An error occurred while fetching the bucket list.

      Your Google Cloud Storage credentials may be incorrect.

      Google SDK Error: "${e.message}"`
      winston.error(
        `${LOG_PREFIX} An error occurred while fetching the bucket list. Google SDK Error: ${e.message} `,
        {webhookId: request.webhookId},
      )
      return form
    }

    if (!(results && results[0] && results[0][0])) {
      form.error = "No buckets in account."
      winston.error(`${LOG_PREFIX} No buckets in account`, {webhookId: request.webhookId})
      return form
    }

    const buckets = results[0]

    form.fields = [{
      label: "Bucket",
      name: "bucket",
      required: true,
      options: buckets.map((b: any) => {
          return {name: b.id, label: b.name}
        }),
      type: "select",
      default: buckets[0].id,
    }, {
      label: "Filename",
      name: "filename",
      type: "string",
    }, {
      label: "Overwrite",
      name: "overwrite",
      options: [{label: "Yes", name: "yes"}, {label: "No", name: "no"}],
      default: "yes",
      description: "If Overwrite is enabled, will use the title or filename and overwrite existing data." +
        " If disabled, a date time will be appended to the name to make the file unique.",
    }]

    return form
  }

  private gcsClientFromRequest(request: Hub.ActionRequest) {
    const credentials = {
      client_email: request.params.client_email,
      private_key: request.params.private_key!.replace(/\\n/g, "\n"),
    }

    return new Storage({
      projectId: request.params.project_id,
      credentials,
      apiEndpoint: "https://storage.googleapis.com",
      useAuthWithCustomEndpoint : true,
    })
  }

}

Hub.addAction(new GoogleCloudStorageAction())
