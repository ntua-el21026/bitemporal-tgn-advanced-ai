"""Original JODIE neural layers, claws-lab/jodie 177409bf, MIT (LICENSE.jodie)."""

import math

import torch
from torch import nn
from torch.nn import functional as F


class NormalLinear(nn.Linear):
    def reset_parameters(self):
        stdv = 1.0 / math.sqrt(self.weight.size(1))
        self.weight.data.normal_(0, stdv)
        if self.bias is not None:
            self.bias.data.normal_(0, stdv)


# THE JODIE MODULE
class JODIE(nn.Module):
    def __init__(self, args, num_features, num_users, num_items):
        super().__init__()

        self.modelname = args.model
        self.embedding_dim = args.embedding_dim
        self.num_users = num_users
        self.num_items = num_items
        self.user_static_embedding_size = num_users
        self.item_static_embedding_size = num_items

        self.initial_user_embedding = nn.Parameter(torch.Tensor(args.embedding_dim))
        self.initial_item_embedding = nn.Parameter(torch.Tensor(args.embedding_dim))

        rnn_input_size_items = rnn_input_size_users = (
            self.embedding_dim + 1 + num_features
        )

        self.item_rnn = nn.RNNCell(rnn_input_size_users, self.embedding_dim)
        self.user_rnn = nn.RNNCell(rnn_input_size_items, self.embedding_dim)

        self.linear_layer1 = nn.Linear(self.embedding_dim, 50)
        self.linear_layer2 = nn.Linear(50, 2)
        self.prediction_layer = nn.Linear(
            self.user_static_embedding_size
            + self.item_static_embedding_size
            + self.embedding_dim * 2,
            self.item_static_embedding_size + self.embedding_dim,
        )
        self.embedding_layer = NormalLinear(1, self.embedding_dim)

    def forward(
        self,
        user_embeddings,
        item_embeddings,
        timediffs=None,
        features=None,
        select=None,
    ):
        if select == "item_update":
            input1 = torch.cat([user_embeddings, timediffs, features], dim=1)
            item_embedding_output = self.item_rnn(input1, item_embeddings)
            return F.normalize(item_embedding_output)

        elif select == "user_update":
            input2 = torch.cat([item_embeddings, timediffs, features], dim=1)
            user_embedding_output = self.user_rnn(input2, user_embeddings)
            return F.normalize(user_embedding_output)

        elif select == "project":
            user_projected_embedding = self.context_convert(
                user_embeddings, timediffs, features
            )
            return user_projected_embedding

    def context_convert(self, embeddings, timediffs, features):
        new_embeddings = embeddings * (1 + self.embedding_layer(timediffs))
        return new_embeddings
