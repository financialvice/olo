import { Equal, Schema } from "effect";
import type { OpenApi } from "effect/http-api";
import { map as mapValues } from "effect/Record";

interface Document {
  paths: Record<string, Record<string, OpenApi.OpenAPISpecOperation>>;
  components: OpenApi.OpenAPIComponents;
}

export const compact = (spec: Partial<Document>, numbers: Record<string, Schema.Top>) => {
  const { paths, components } = spec;
  if (!paths || !components) return spec;
  const security = Object.keys(components.securitySchemes).map((key) => ({ [key]: [] }));
  const responses: Record<string, OpenApi.OpenApiSpecResponse> = {};
  const parameters: Record<string, OpenApi.OpenAPISpecParameter> = {};
  const operation = (op: OpenApi.OpenAPISpecOperation) => ({
    ...op,
    security: Equal.equals(op.security, security) ? undefined : op.security,
    parameters: op.parameters.length
      ? op.parameters.map((param) => {
          const number = param.in === "query" ? numbers[param.name] : undefined;
          const { description, ...schema }: { description?: string } = number
            ? Schema.toJsonSchemaDocument(number).schema
            : param.schema;
          const value = { ...param, description, schema };
          const key = param.name === "id" ? `${op.tags[0]}.id` : param.name;
          parameters[key] ??= value;
          return Equal.equals(parameters[key], value) ? { $ref: `#/components/parameters/${key}` } : value;
        })
      : undefined,
    responses: mapValues(op.responses, (response, status) => {
      const ref = response.content?.["application/json"]?.schema.$ref;
      if (Number(status) < 400 && typeof ref !== "string") return response;
      const key = Number(status) < 400 && typeof ref === "string" ? ref.slice(ref.lastIndexOf("/") + 1) : status;
      responses[key] ??= response;
      return Equal.equals(responses[key], response) ? { $ref: `#/components/responses/${key}` } : response;
    }),
  });
  return {
    ...spec,
    security,
    paths: mapValues(paths, (methods) => mapValues(methods, operation)),
    components: { ...components, responses, parameters },
  };
};
