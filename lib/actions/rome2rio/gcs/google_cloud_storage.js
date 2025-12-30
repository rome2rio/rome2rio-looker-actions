"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.GoogleCloudStorageAction = void 0;
const winston = require("winston");
const stream_1 = require("stream");
const http_errors_1 = require("../../../error_types/http_errors");
const utils_1 = require("../../../error_types/utils");
const Hub = require("../../../hub");
const action_response_1 = require("../../../hub/action_response");
const { Storage } = require("@google-cloud/storage");
const FILE_EXTENSION = new RegExp(/(.*)\.(.*)$/);
const LOG_PREFIX = "[Rome2Rio Google Cloud Storage]";
class GoogleCloudStorageAction extends Hub.Action {
    constructor() {
        super(...arguments);
        this.name = "r2r_google_cloud_storage";
        this.label = "Rome2Rio Google Cloud Storage";
        this.iconName = "google/gcs/r2r.svg";
        this.description = "Write data files to a Google Cloud Storage bucket.";
        this.supportedActionTypes = [Hub.ActionType.Dashboard, Hub.ActionType.Query];
        this.usesStreaming = true;
        this.requiredFields = [];
        this.params = [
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
        ];
    }
    async execute(request) {
        var _a, _b, _c, _d, _e;
        const response = new Hub.ActionResponse();
        if (!request.formParams.bucket) {
            const error = (0, action_response_1.errorWith)(http_errors_1.HTTP_ERROR.bad_request, `${LOG_PREFIX} needs a GCS bucket specified.`);
            response.success = false;
            response.error = error;
            response.message = error.message;
            response.webhookId = request.webhookId;
            winston.error(`${error.message}`, { error, webhookId: request.webhookId });
            return response;
        }
        let filename = request.formParams.filename || request.suggestedFilename();
        // If the overwrite formParam exists and it is "no" - ensure a timestamp is appended
        if (request.formParams.overwrite && request.formParams.overwrite === "no") {
            const captures = filename.match(FILE_EXTENSION);
            if (captures && captures.length > 1) {
                filename = captures[1] + `_${Date.now()}.` + captures[2];
            }
            else {
                filename += `_${Date.now()}`;
            }
        }
        if (!filename) {
            const error = (0, action_response_1.errorWith)(http_errors_1.HTTP_ERROR.bad_request, `${LOG_PREFIX} request did not contain filename, or invalid filename was provided.`);
            response.success = false;
            response.error = error;
            response.message = error.message;
            response.webhookId = request.webhookId;
            winston.error(`${error.message}`, { error, webhookId: request.webhookId });
            return response;
        }
        // Validate GCS credentials
        if (!request.params.client_email || !request.params.private_key || !request.params.project_id) {
            const error = (0, action_response_1.errorWith)(http_errors_1.HTTP_ERROR.bad_request, `${LOG_PREFIX} Missing required GCS credentials (client_email, private_key, or project_id).`);
            response.success = false;
            response.error = error;
            response.message = error.message;
            response.webhookId = request.webhookId;
            winston.error(`${error.message}`, {
                error,
                webhookId: request.webhookId,
                hasClientEmail: !!request.params.client_email,
                hasPrivateKey: !!request.params.private_key,
                hasProjectId: !!request.params.project_id,
            });
            return response;
        }
        let gcs;
        let file;
        let writeStream;
        try {
            gcs = this.gcsClientFromRequest(request);
        }
        catch (e) {
            const error = (0, action_response_1.errorWith)(http_errors_1.HTTP_ERROR.bad_request, `${LOG_PREFIX} Failed to create GCS client: ${e.message}`);
            response.success = false;
            response.error = error;
            response.message = error.message;
            response.webhookId = request.webhookId;
            winston.error(`${error.message}`, { error, webhookId: request.webhookId });
            return response;
        }
        try {
            file = gcs.bucket(request.formParams.bucket).file(filename);
            writeStream = file.createWriteStream({
                metadata: {
                    contentType: (_b = (_a = request.attachment) === null || _a === void 0 ? void 0 : _a.mime) !== null && _b !== void 0 ? _b : "application/octet-stream",
                },
            });
        }
        catch (e) {
            const error = (0, action_response_1.errorWith)(http_errors_1.HTTP_ERROR.bad_request, `${LOG_PREFIX} Failed to create write stream: ${e.message}`);
            response.success = false;
            response.error = error;
            response.message = error.message;
            response.webhookId = request.webhookId;
            winston.error(`${error.message}`, {
                error,
                webhookId: request.webhookId,
                bucket: request.formParams.bucket,
                filename,
            });
            return response;
        }
        // Check if request has streaming data or attachment
        const hasDownloadUrl = !!((_c = request.scheduledPlan) === null || _c === void 0 ? void 0 : _c.downloadUrl);
        const hasAttachment = !!(request.attachment && request.attachment.dataBuffer);
        winston.info(`${LOG_PREFIX} Starting upload`, {
            webhookId: request.webhookId,
            bucket: request.formParams.bucket,
            filename,
            hasDownloadUrl,
            hasAttachment,
            contentType: (_e = (_d = request.attachment) === null || _d === void 0 ? void 0 : _d.mime) !== null && _e !== void 0 ? _e : "application/octet-stream",
        });
        try {
            await request.stream(async (readable) => {
                if (!readable) {
                    throw new Error("Readable stream is null or undefined");
                }
                return new Promise((resolve, reject) => {
                    let hasError = false;
                    let bytesReceived = 0;
                    // Create a pass-through stream to validate and monitor data chunks
                    const validationStream = new stream_1.Transform({
                        transform(chunk, encoding, callback) {
                            try {
                                // Ensure chunk is a Buffer
                                if (!chunk) {
                                    winston.error(`${LOG_PREFIX} Received null/undefined chunk`, {
                                        webhookId: request.webhookId,
                                    });
                                    callback(new Error("Received null or undefined chunk"));
                                    return;
                                }
                                // Convert to Buffer if needed
                                let buffer;
                                if (Buffer.isBuffer(chunk)) {
                                    buffer = chunk;
                                }
                                else if (typeof chunk === "string") {
                                    buffer = Buffer.from(chunk, encoding);
                                }
                                else if (chunk.length !== undefined) {
                                    buffer = Buffer.from(chunk);
                                }
                                else {
                                    winston.error(`${LOG_PREFIX} Received invalid chunk type`, {
                                        webhookId: request.webhookId,
                                        chunkType: typeof chunk,
                                    });
                                    callback(new Error(`Invalid chunk type: ${typeof chunk}`));
                                    return;
                                }
                                bytesReceived += buffer.length;
                                callback(null, buffer);
                            }
                            catch (err) {
                                winston.error(`${LOG_PREFIX} Error processing chunk: ${err.message}`, {
                                    error: err,
                                    webhookId: request.webhookId,
                                });
                                callback(err);
                            }
                        },
                    });
                    readable
                        .on("error", (error) => {
                        hasError = true;
                        winston.error(`${LOG_PREFIX} Readable stream error: ${error.message}`, {
                            error,
                            webhookId: request.webhookId,
                            bytesReceived,
                        });
                        validationStream.destroy();
                        if (writeStream && !writeStream.destroyed) {
                            writeStream.destroy();
                        }
                        reject(error);
                    })
                        .pipe(validationStream)
                        .on("error", (error) => {
                        if (!hasError) {
                            hasError = true;
                            winston.error(`${LOG_PREFIX} Validation stream error: ${error.message}`, {
                                error,
                                webhookId: request.webhookId,
                                bytesReceived,
                            });
                            if (writeStream && !writeStream.destroyed) {
                                writeStream.destroy();
                            }
                            reject(error);
                        }
                    })
                        .pipe(writeStream)
                        .on("error", (error) => {
                        if (!hasError) {
                            hasError = true;
                            winston.error(`${LOG_PREFIX} Write stream error: ${error.message}`, {
                                error,
                                errorStack: error.stack,
                                webhookId: request.webhookId,
                                bytesReceived,
                            });
                            if (writeStream && !writeStream.destroyed) {
                                writeStream.destroy();
                            }
                            reject(error);
                        }
                    })
                        .on("finish", () => {
                        winston.info(`${LOG_PREFIX} Upload completed successfully`, {
                            webhookId: request.webhookId,
                            bucket: request.formParams.bucket,
                            filename,
                            bytesUploaded: bytesReceived,
                        });
                        resolve(undefined);
                    });
                });
            });
            return new Hub.ActionResponse({ success: true });
        }
        catch (e) {
            const errorType = (0, utils_1.getHttpErrorType)(e, this.name);
            const errorMessage = (e === null || e === void 0 ? void 0 : e.message) || String(e) || "Unknown error";
            const error = (0, action_response_1.errorWith)(errorType, `${LOG_PREFIX} ${errorMessage}`);
            response.success = false;
            response.error = error;
            response.message = error.message;
            response.webhookId = request.webhookId;
            winston.error(`${LOG_PREFIX} Error uploading file. Error: ${error.message}`, {
                error,
                errorStack: e === null || e === void 0 ? void 0 : e.stack,
                webhookId: request.webhookId,
                bucket: request.formParams.bucket,
                filename,
            });
            return response;
        }
    }
    async form(request) {
        const form = new Hub.ActionForm();
        const gcs = this.gcsClientFromRequest(request);
        let results;
        try {
            results = await gcs.getBuckets();
        }
        catch (e) {
            form.error = `An error occurred while fetching the bucket list.

      Your Google Cloud Storage credentials may be incorrect.

      Google SDK Error: "${e.message}"`;
            winston.error(`${LOG_PREFIX} An error occurred while fetching the bucket list. Google SDK Error: ${e.message} `, { webhookId: request.webhookId });
            return form;
        }
        if (!(results && results[0] && results[0][0])) {
            form.error = "No buckets in account.";
            winston.error(`${LOG_PREFIX} No buckets in account`, { webhookId: request.webhookId });
            return form;
        }
        const buckets = results[0];
        form.fields = [{
                label: "Bucket",
                name: "bucket",
                required: true,
                options: buckets.map((b) => {
                    return { name: b.id, label: b.name };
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
                options: [{ label: "Yes", name: "yes" }, { label: "No", name: "no" }],
                default: "yes",
                description: "If Overwrite is enabled, will use the title or filename and overwrite existing data." +
                    " If disabled, a date time will be appended to the name to make the file unique.",
            }];
        return form;
    }
    gcsClientFromRequest(request) {
        const credentials = {
            client_email: request.params.client_email,
            private_key: request.params.private_key.replace(/\\n/g, "\n"),
        };
        return new Storage({
            projectId: request.params.project_id,
            credentials,
            apiEndpoint: "https://storage.googleapis.com",
            useAuthWithCustomEndpoint: true,
        });
    }
}
exports.GoogleCloudStorageAction = GoogleCloudStorageAction;
Hub.addAction(new GoogleCloudStorageAction());
